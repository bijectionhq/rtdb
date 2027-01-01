//! A session's settings (Pass N §2 `SessionSettings`, I09-34): one typed value, swapped whole on every `SET`, `RESET`
//! and `DISCARD ALL`.
//!
//! The typed settings are the database, time zone, search path, default access mode, statement timeout (its default
//! taken from the node's configuration), pinned clock and application name; every other name a client sets is an
//! opaque user GUC. One that PostgreSQL knows and that would change what is allowed or what an answer means is taken only with
//! the value that holds here, and a name without a dot that nobody knows is refused (`settings/known.rs`). No setting is a capability chain, a retry key or an await floor.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_schema_vocab::control_modes::AccessMode;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use rtdb_value::timestamp::Timestamp;
use carried_step::{access_reply, carried, notification};
use settings_step::{Path, Unit, WireDuration};
use settings_w41_step::Standing;
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod timeout_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settings_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settings_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settings_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod zone_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock;
mod known;

pub use clock::SessionClock;

const INVALID_SETTING: Code = Code::new("rtdb.session/invalid-setting", Kind::Incorrect(IncorrectKind::Invalid));

/// The names that `SET` binds to a typed setting, so none is ever a user GUC.
const TYPED: [&str; 5] = ["timezone", "search_path", "application_name", "statement_timeout", known::READ_ONLY];

/// A session's settings: typed fields and opaque user GUCs, never a reserved parameter name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSettings {
    database: String,
    timezone: String,
    search_path: Vec<String>,
    default_access: Option<AccessMode>,
    statement_timeout: Option<Duration>,
    clock: SessionClock,
    application_name: Option<String>,
    user_gucs: BTreeMap<String, String>,
}

/// The settings that one message of a client states. A field that states nothing keeps what stands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SettingsUpdate {
    pub timezone: Option<String>,
    /// Empty states nothing.
    pub search_path: Vec<String>,
    pub default_read_only: Option<bool>,
    /// Zero turns the timeout off.
    pub statement_timeout: Option<Duration>,
    pub pinned_clock: Option<Timestamp>,
    pub application_name: Option<String>,
    /// By the names as the client gave them.
    pub user_gucs: BTreeMap<String, String>,
}

impl SettingsUpdate {
    /// States the statement timeout by the signed parts in which a protocol carries it.
    pub fn with_timeout_parts(mut self, seconds: i64, nanos: i32) -> Result<Self> {
        self.statement_timeout = Some(match settings_step::wire_duration(seconds, nanos) {
            WireDuration::Invalid => return Err(Anomaly::from_code(INVALID_SETTING, "Invalid statement timeout duration")),
            WireDuration::Disabled => Duration::ZERO,
            WireDuration::Enabled { seconds, nanos } => Duration::new(seconds, nanos),
        });
        Ok(self)
    }

    /// States the pinned clock by the parts since the epoch in which a protocol carries it.
    pub fn with_clock_parts(mut self, seconds: i64, nanos: i32) -> Result<Self> {
        let at = rtdb_value::epoch_timestamp::from_epoch_parts(seconds, nanos)
            .map_err(|_| Anomaly::from_code(INVALID_SETTING, "Invalid pinned clock timestamp"))?;
        self.pinned_clock = Some(at);
        Ok(self)
    }
}

impl SessionSettings {
    /// The settings a session opens with: its database, the node's time zone and statement timeout, the `public`
    /// search path, a live clock, no default access mode, no application name and no user GUCs.
    pub fn new(database: impl Into<String>, timezone: &str, statement_timeout: Option<Duration>) -> Result<Self> {
        Ok(Self {
            database: database.into(),
            timezone: rtdb_lang::normalize_timezone(timezone)?,
            search_path: vec!["public".into()],
            default_access: None,
            statement_timeout: statement_timeout.filter(|limit| settings_step::timeout_enabled(limit.as_secs(), limit.subsec_nanos())),
            clock: SessionClock::Live,
            application_name: None,
            user_gucs: BTreeMap::new(),
        })
    }

    pub fn database(&self) -> &str { &self.database }
    pub fn timezone(&self) -> &str { &self.timezone }
    pub fn search_path(&self) -> &[String] { &self.search_path }
    pub fn default_access(&self) -> Option<AccessMode> { self.default_access }
    /// How long one statement may run ([`crate::StatementTime`]), and how long a commit is sent again while it is not
    /// decided; `None` disables both (`statement_timeout = 0`).
    pub fn statement_timeout(&self) -> Option<Duration> { self.statement_timeout }
    pub fn clock(&self) -> SessionClock { self.clock }
    pub fn application_name(&self) -> Option<&str> { self.application_name.as_deref() }
    pub(crate) fn traffic_lane(&self) -> Result<rtdb_budget::traffic_lane::TrafficLane> {
        use rtdb_budget::traffic_lane::TrafficLane;
        let stated = self.user_guc(rtdb_domain::traffic_lane::SETTING).map(TrafficLane::parse);
        settings_w29_step::stated(stated, Some(TrafficLane::Interactive))
            .ok_or_else(|| Anomaly::from_code(INVALID_SETTING, "Invalid traffic lane"))
    }

    pub fn user_guc(&self, name: &str) -> Option<&str> { self.user_gucs.get(name).map(String::as_str) }
    pub fn user_gucs(&self) -> impl Iterator<Item = (&str, &str)> + Clone {
        self.user_gucs.iter().map(|(name, value)| (name.as_str(), value.as_str()))
    }

    pub fn with_database(mut self, database: impl rtdb_value::error::Wording) -> Self { self.database = database.worded(); self }
    pub fn with_timezone(mut self, timezone: &str) -> Result<Self> { self.timezone = rtdb_lang::normalize_timezone(timezone)?; Ok(self) }
    pub fn with_default_access(mut self, access: Option<AccessMode>) -> Self { self.default_access = access; self }
    pub fn with_clock(mut self, clock: SessionClock) -> Self { self.clock = clock; self }
    pub fn with_application_name(mut self, name: Option<String>) -> Self { self.application_name = name; self }
    pub fn with_statement_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.statement_timeout = timeout.filter(|limit| settings_step::timeout_enabled(limit.as_secs(), limit.subsec_nanos()));
        self
    }

    /// `SET name = value`, or `RESET name` with `None`, which returns a typed setting to its value in `initial`.
    /// `timezone`, `search_path`, `application_name`, `statement_timeout` and `default_transaction_read_only` are typed; any other name is a user GUC,
    /// which a reset returns to its value in `initial`, or removes. The case of a name has no bearing, as in PostgreSQL.
    pub fn set(self, name: &str, value: Option<&str>, initial: &Self) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "timezone" => self.with_timezone(settings_w29_step::stated(value, initial.timezone.as_str())),
            "search_path" => Ok(Self {
                search_path: settings_w29_step::stated(value.map(parse_search_path).transpose()?, initial.search_path.clone()), ..self
            }),
            "application_name" =>
                Ok(self.with_application_name(settings_w29_step::stated_or(value.map(str::to_owned), initial.application_name.clone()))),
            lower => self.set_bound(name, lower, value, initial),
        }
    }

    /// Sets what bounds each statement or transaction, or a user GUC. `name` is how the client spelled `lower`.
    fn set_bound(self, name: &str, lower: &str, value: Option<&str>, initial: &Self) -> Result<Self> {
        match lower {
            "statement_timeout" => Ok(self.with_statement_timeout(
                settings_w29_step::stated(value.map(parse_statement_timeout).transpose()?, initial.statement_timeout))),
            known::READ_ONLY => Ok(self.with_default_access(
                settings_w29_step::stated(value.map(|value| parse_read_only(name, value)).transpose()?, initial.default_access))),
            guc => self.with_guc(guc, value, initial),
        }
    }

    /// Sets the user GUC `name`, or returns it to its value in `initial`, where one that has none there is removed.
    fn with_guc(mut self, name: &str, value: Option<&str>, initial: &Self) -> Result<Self> {
        if let Some(value) = value {
            refuse_identity(name, value)?;
            known::refuse_unobeyed(name, value)?;
        }
        match settings_w29_step::stated_or(value.map(str::to_owned), initial.user_gucs.get(name).cloned()) {
            Some(value) => { self.user_gucs.insert(name.to_owned(), value); }
            None => { self.user_gucs.remove(name); }
        }
        Ok(self)
    }

    /// Whether `name` says something of the server or of the connection, which no client sets.
    pub fn is_fact(name: &str) -> bool { known::FACTS.contains(&name) }

    /// Keeps what the server says of itself or of the connection, for `SHOW`.
    pub(crate) fn with_fact(mut self, name: &str, value: &str) -> Self {
        self.user_gucs.insert(name.to_owned(), value.to_owned());
        self
    }

    /// `SHOW name`: a typed setting rendered as PostgreSQL renders it, or a user GUC.
    pub fn show(&self, name: &str) -> Option<String> {
        match name {
            "timezone" => Some(self.timezone.clone()),
            "search_path" => Some(self.search_path.join(", ")),
            "application_name" => self.application_name.clone(),
            name => self.show_bound(name),
        }
    }

    fn show_bound(&self, name: &str) -> Option<String> {
        match name {
            "statement_timeout" => Some(render_statement_timeout(self.statement_timeout)),
            known::READ_ONLY => access_reply(true, self.default_access == Some(AccessMode::ReadOnly), "on", "off").map(str::to_owned),
            name => self.user_gucs.get(name).cloned(),
        }
    }

    /// How a client is told of a setting that it just set to `given`. Drivers compare the text of the access mode.
    pub fn told(&self, name: &str, given: String) -> String {
        access_reply(name == known::READ_ONLY, self.default_access == Some(AccessMode::ReadOnly), "on", "off")
            .map_or(given, str::to_owned)
    }

    /// The settings with another value than in `earlier`, by the name and the text of [`Self::show`]. One that has no value
    /// any more is left out, because there is none to name.
    pub(crate) fn changed_from(&self, earlier: &Self) -> Vec<(String, String)> {
        TYPED.into_iter().chain(self.user_gucs.keys().map(String::as_str))
            .filter_map(|name| {
                let value = self.show(name);
                let changed = earlier.show(name) != value;
                notification(value, changed).map(|value| (name.to_owned(), value))
            })
            .collect()
    }

    /// These settings with each one that differs between `since` and `now` as it is in `now`. The database is the session's own.
    pub(crate) fn with_changes(self, since: &Self, now: &Self) -> Self {
        fn field<T: PartialEq + Clone>(stands: T, since: &T, now: &T) -> T { carried(stands, now.clone(), since != now) }
        // Every field is named, so that a new setting cannot be forgotten.
        let Self { database, timezone, search_path, default_access, statement_timeout, clock, application_name, mut user_gucs } = self;
        for name in since.user_gucs.keys().chain(now.user_gucs.keys()) {
            let (before, after) = (since.user_gucs.get(name), now.user_gucs.get(name));
            match carried(user_gucs.get(name).cloned(), after.cloned(), before != after) {
                Some(value) => { user_gucs.insert(name.clone(), value); }
                None => { user_gucs.remove(name); }
            }
        }
        Self {
            database,
            timezone: field(timezone, &since.timezone, &now.timezone),
            search_path: field(search_path, &since.search_path, &now.search_path),
            default_access: field(default_access, &since.default_access, &now.default_access),
            statement_timeout: field(statement_timeout, &since.statement_timeout, &now.statement_timeout),
            clock: field(clock, &since.clock, &now.clock),
            application_name: field(application_name, &since.application_name, &now.application_name),
            user_gucs,
        }
    }

    /// `DISCARD ALL`: every setting returns to `initial` except the database and the application name.
    pub fn discarded(&self, initial: &Self) -> Self {
        Self { database: self.database.clone(), application_name: self.application_name.clone(), ..initial.clone() }
    }

    /// Applies what a client stated: every field that it states replaces the setting, the rest stay; `database` names
    /// the catalog that its database resolved to. A typed setting named among the user GUCs is refused in any
    /// case, and so is a name that comes in two.
    pub fn applying(&self, update: SettingsUpdate, database: Option<String>) -> Result<Self> {
        let SettingsUpdate { timezone, search_path, default_read_only, statement_timeout, pinned_clock, application_name, user_gucs } = update;
        let mut next = self.clone();
        next.database = settings_w29_step::stated(database, next.database);
        if let Some(timezone) = timezone {
            next = next.with_timezone(&timezone)?;
        }
        next = next.with_stated_path(search_path)?;
        let access = |read_only| settings_w29_step::wire_access(read_only, AccessMode::ReadOnly, AccessMode::ReadWrite);
        next.default_access = settings_w29_step::stated_or(default_read_only.map(access), next.default_access);
        if statement_timeout.is_some() {
            next = next.with_statement_timeout(statement_timeout);
        }
        if let Some(at) = pinned_clock {
            next.clock = SessionClock::Fixed(at.into());
        }
        next.application_name = settings_w29_step::stated_or(application_name, next.application_name);
        next.user_gucs.extend(stated_gucs(user_gucs)?);
        Ok(next)
    }

    /// Replaces the search path by one that a client stated. An empty one states none.
    fn with_stated_path(mut self, path: Vec<String>) -> Result<Self> {
        match settings_step::path_given(path.len(), path.iter().any(String::is_empty)) {
            Path::Unchanged => {}
            Path::Unnamed => return Err(Anomaly::from_code(INVALID_SETTING, "A schema of the search_path has no name")),
            Path::Replace => self.search_path = path,
        }
        Ok(self)
    }

    /// The bytes a held copy of these settings retains, charged to the session's memory budget.
    fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = settings_step::fixed_bytes(
            self.database.capacity(), self.timezone.capacity(), self.application_name.as_ref().map(String::capacity),
        );
        for part in &self.search_path {
            bytes = bytes.and_then(|bytes| settings_step::with_text(bytes, part.capacity()));
        }
        for (name, value) in &self.user_gucs {
            bytes = bytes.and_then(|bytes| settings_step::with_guc(bytes, name.capacity(), value.capacity()));
        }
        bytes.ok_or_else(|| Anomaly::from_code(crate::errors::SESSION_ALLOCATION, "Session allocation size exceeds usize"))
    }
}

/// One session's current settings with the memory they retain: replaced, never mutated, so a handle to them stops
/// matching once any setting changes.
pub(crate) struct HeldSettings {
    pub(crate) settings: SessionSettings,
    _reservation: Arc<MemoryReservation>,
}

impl HeldSettings {
    pub(crate) fn charge(settings: SessionSettings, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(settings.retained_bytes()?)?;
        Ok(Arc::new(Self { settings, _reservation: reservation }))
    }
}

/// The settings a front end last told its client ([`crate::session::SessionState::told`]), with the memory they retain.
#[derive(Clone)]
pub struct ToldSettings(pub(crate) Arc<HeldSettings>);

impl ToldSettings {
    /// Whether no setting was replaced between the two.
    pub fn is(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

/// Weak identity of a session's settings; stops matching as soon as any setting is replaced.
#[derive(Clone)]
pub struct SessionSettingsHandle(pub(crate) Weak<HeldSettings>);

/// The user GUCs that a client stated, by their names in lower case.
fn stated_gucs(gucs: impl IntoIterator<Item = (String, String)>) -> Result<BTreeMap<String, String>> {
    let mut given = BTreeMap::new();
    for (name, value) in gucs {
        let name = name.to_ascii_lowercase();
        let standing = settings_w41_step::standing(TYPED.contains(&name.as_str()), given.contains_key(&name));
        admit_guc(&name, &value, standing)?;
        given.insert(name, value);
    }
    Ok(given)
}

/// A typed name is refused before its value is read, and a repeated one after it.
fn admit_guc(name: &str, value: &str, standing: Standing) -> Result<()> {
    if matches!(standing, Standing::Typed) {
        return Err(Anomaly::from_code(INVALID_SETTING, format!("\"{name}\" is a typed setting, not a user setting")));
    }
    refuse_identity(name, value)?;
    known::refuse_unobeyed(name, value)?;
    if matches!(standing, Standing::Twice) {
        return Err(Anomaly::from_code(INVALID_SETTING, format!("\"{name}\" is given twice")));
    }
    Ok(())
}

/// Whether a setting names whose rights the session has.
pub(crate) fn is_identity(name: &str) -> bool {
    ["role", "session_authorization"].iter().any(|setting| name.eq_ignore_ascii_case(setting))
}

/// Refuses a setting that asks for the rights of someone else. Kept as a user setting it would change nothing, and a client
/// that gives rights up would go on with all of them.
fn refuse_identity(name: &str, value: &str) -> Result<()> {
    let value = value.trim();
    if !settings_step::asks_other_rights(is_identity(name), value.eq_ignore_ascii_case("none"), value.eq_ignore_ascii_case("default")) {
        return Ok(());
    }
    Err(Anomaly::from_code(crate::errors::IDENTITY_SETTING, format!(
        "\"{name}\" cannot change the rights of a session: connect as the principal that has the rights you want")))
}

/// Parses the value of `default_transaction_read_only`, which the client named `name`. `off` leaves the access of a
/// transaction to its first statement, which may write.
fn parse_read_only(name: &str, value: &str) -> Result<Option<AccessMode>> {
    settings_w29_step::read_only_default(known::boolean(value), AccessMode::ReadOnly)
        .ok_or_else(|| Anomaly::from_code(INVALID_SETTING, format!("parameter \"{name}\" requires a Boolean value")))
}

/// Parses a `search_path` value: comma-separated schema names, each trimmed and unquoted.
#[allow(clippy::indexing_slicing, reason = "name_span removes only paired one-byte ASCII quotes from the ends of the string.")]
fn parse_search_path(value: &str) -> Result<Vec<String>> {
    let path: Vec<String> = value.split(',').map(str::trim).filter(|part| !part.is_empty())
        .map(|part| {
            let (start, end) = settings_step::name_span(part.len(), part.starts_with('"'), part.ends_with('"'));
            part[start..end].to_owned()
        })
        .collect();
    if path.is_empty() {
        return Err(Anomaly::from_code(INVALID_SETTING, "search_path requires at least one schema"));
    }
    Ok(path)
}

/// Parses a `statement_timeout` value as PostgreSQL does: an integer in milliseconds, or an integer with one of the
/// units `us`, `ms`, `s`, `min`, `h`, `d`; zero disables the timeout.
pub fn parse_statement_timeout(value: &str) -> Result<Option<Duration>> {
    let value = value.trim();
    let split = settings_w29_step::stated(value.find(|character: char| !character.is_ascii_digit()), value.len());
    let (number, unit) = value.split_at(split);
    let invalid = || Anomaly::from_code(INVALID_SETTING, format!("invalid value for parameter \"statement_timeout\": \"{value}\""));
    let number: u64 = number.parse().map_err(|_| invalid())?;
    let unit = timeout_unit(unit.trim()).ok_or_else(invalid)?;
    let micros = settings_step::timeout_micros(number, unit).ok_or_else(invalid)?;
    Ok(settings_step::enabled_micros(micros).map(Duration::from_micros))
}

/// The names that PostgreSQL gives the units. A number without one counts milliseconds.
const TIMEOUT_UNITS: [(&str, Unit); 7] = [
    ("us", Unit::Micros), ("", Unit::Millis), ("ms", Unit::Millis), ("s", Unit::Seconds), ("min", Unit::Minutes), ("h", Unit::Hours), ("d", Unit::Days),
];

fn timeout_unit(name: &str) -> Option<Unit> {
    TIMEOUT_UNITS.iter().find(|(known, _)| *known == name).map(|(_, unit)| *unit)
}

/// Renders a statement timeout as PostgreSQL's `SHOW statement_timeout` does: `0` when disabled, else the largest unit
/// that divides it. A part of a microsecond counts as one, so that a timeout never reads as disabled.
fn render_statement_timeout(timeout: Option<Duration>) -> String {
    let Some(timeout) = timeout else { return "0".into() };
    let micros = timeout_step::shown_micros(timeout.as_nanos());
    let (number, unit) = settings_step::shown_timeout(micros);
    let suffix = settings_step::named_unit(unit, "us", "ms", "s", "min", "h", "d");
    format!("{number}{suffix}")
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::instant_text::Instant;

    use super::*;

    #[test]
    fn traffic_lane_is_checked_when_set_and_reset() {
        use rtdb_budget::traffic_lane::TrafficLane;
        use rtdb_domain::traffic_lane::SETTING;
        let base = initial();
        assert_eq!(base.traffic_lane().unwrap(), TrafficLane::Interactive);
        let invalid = base.clone().with_fact(SETTING, "bad");
        assert_eq!(invalid.traffic_lane().unwrap_err().code, INVALID_SETTING);
        let bulk = base.clone().set(SETTING, Some("BULK"), &base).unwrap();
        assert_eq!(bulk.traffic_lane().unwrap(), TrafficLane::Bulk);
        assert!(base.clone().set(SETTING, Some("bad"), &base).is_err());
        assert_eq!(bulk.set(SETTING, None, &base).unwrap().traffic_lane().unwrap(), TrafficLane::Interactive);
    }

    fn initial() -> SessionSettings {
        SessionSettings::new("app", "UTC", Some(Duration::from_secs(30))).unwrap()
    }

    #[test]
    fn settings_charge_each_text_once_and_refuse_overflow() {
        assert_eq!(settings_step::fixed_bytes(1, 2, None), Some(643));
        assert_eq!(settings_step::fixed_bytes(1, 2, Some(0)), Some(707));
        assert_eq!(settings_step::fixed_bytes(usize::MAX - 640, 0, None), Some(usize::MAX));
        assert_eq!(settings_step::fixed_bytes(usize::MAX - 640, 0, Some(0)), None);
        assert_eq!(settings_step::with_guc(usize::MAX - 387, 1, 2), Some(usize::MAX));
        assert_eq!(settings_step::with_guc(usize::MAX - 386, 1, 2), None);
    }

    #[test]
    fn schema_quotes_only_strip_a_pair_on_character_boundaries() {
        assert_eq!(parse_search_path(r#""été", "λ, ", "" "#).unwrap(), ["été", "\"λ", "\"", ""]);
    }

    #[test]
    fn a_setting_never_pretends_to_change_the_rights_of_a_session() {
        let initial = SessionSettings::new("rtdb", "UTC", None).unwrap();
        for name in ["role", "ROLE", "session_authorization"] {
            assert_eq!(initial.clone().set(name, Some("reader"), &initial).unwrap_err().code, crate::errors::IDENTITY_SETTING);
            initial.clone().set(name, Some("none"), &initial).unwrap();
            initial.clone().set(name, Some(" DeFAult "), &initial).unwrap();
            initial.clone().set(name, None, &initial).unwrap();
            let update = SettingsUpdate { user_gucs: [(name.to_owned(), "reader".to_owned())].into(), ..Default::default() };
            assert_eq!(initial.applying(update, None).unwrap_err().code, crate::errors::IDENTITY_SETTING);
        }
    }

    #[test]
    fn the_read_only_default_is_one_setting_under_both_of_its_names() {
        let initial = SessionSettings::new("rtdb", "UTC", None).unwrap();
        let name = "default_transaction_read_only";
        assert_eq!(initial.show(name).as_deref(), Some("off"));
        let set = initial.clone().set(name, Some("true"), &initial).unwrap();
        assert_eq!(set, initial.clone().with_default_access(Some(AccessMode::ReadOnly)));
        assert_eq!((set.show(name).as_deref(), set.told(name, "true".into()).as_str()), (Some("on"), "on"));
        assert_eq!(set.changed_from(&initial), [(name.into(), "on".into())]);
        assert_eq!(initial.clone().set(name, None, &set).unwrap(), set, "RESET returns to what the session opened with");
        assert_eq!(set.set(name, Some("off"), &initial).unwrap(), initial);
        assert_eq!(initial.clone().set(name, Some("perhaps"), &initial).unwrap_err().code, INVALID_SETTING);
    }

    #[test]
    fn session_clock_distinguishes_live_and_fixed_instants() {
        assert_eq!(SessionClock::default(), SessionClock::Live);
        assert!(!SessionClock::Live.is_fixed());
        assert_eq!(SessionClock::Live.fixed(), None);
        let at = Instant::from(Timestamp(1_700_000_000_000_000));
        let fixed = SessionClock::from_option(Some(at));
        assert_eq!(fixed, SessionClock::Fixed(at));
        assert!(fixed.is_fixed());
        assert_eq!(fixed.fixed(), Some(at));
        assert_eq!(SessionClock::from_option(None), SessionClock::Live);
    }

    #[test]
    fn typed_names_set_typed_fields_and_every_other_known_name_is_an_opaque_user_guc() {
        let initial = initial();
        let set = initial.clone()
            .set("statement_timeout", Some("5s"), &initial).unwrap()
            .set("search_path", Some("app, \"Other\""), &initial).unwrap()
            .set("application_name", Some("psql"), &initial).unwrap()
            .set("datestyle", Some("ISO"), &initial).unwrap()
            .set("app.user", Some("mallory"), &initial).unwrap();
        assert!(set.clone().set("user", Some("mallory"), &initial).is_err());
        assert_eq!(set.statement_timeout(), Some(Duration::from_secs(5)));
        assert_eq!(set.search_path(), ["app".to_owned(), "Other".to_owned()]);
        assert_eq!(set.application_name(), Some("psql"));
        assert_eq!(set.user_guc("datestyle"), Some("ISO"));
        assert_eq!(set.user_guc("app.user"), Some("mallory"));
        assert_eq!(set.user_guc("statement_timeout"), None);
        assert_eq!(set.show("statement_timeout").as_deref(), Some("5s"));
        assert_eq!(set.show("search_path").as_deref(), Some("app, Other"));
    }

    #[test]
    fn a_name_is_the_same_setting_in_any_case_and_a_reset_gives_a_user_guc_the_value_it_opened_with() {
        let opened = initial();
        let opened = opened.clone().set("app.tenant", Some("7"), &opened).unwrap();
        let set = opened.clone().set("Search_Path", Some("app"), &opened).unwrap().set("App.Tenant", Some("8"), &opened).unwrap();
        assert_eq!((set.search_path(), set.user_guc("app.tenant")), (&["app".to_owned()][..], Some("8")));
        assert_eq!(set.set("search_path", None, &opened).unwrap().set("app.tenant", None, &opened).unwrap(), opened);
    }

    #[test]
    fn a_reset_returns_a_typed_setting_to_its_initial_value_and_removes_a_user_guc() {
        let initial = initial();
        let set = initial.clone()
            .set("statement_timeout", Some("0"), &initial).unwrap()
            .set("extra_float_digits", Some("3"), &initial).unwrap();
        assert_eq!(set.statement_timeout(), None);
        assert_eq!(set.show("statement_timeout").as_deref(), Some("0"));
        let reset = set.set("statement_timeout", None, &initial).unwrap().set("extra_float_digits", None, &initial).unwrap();
        assert_eq!(reset, initial);
    }

    #[test]
    fn a_change_is_told_by_name_and_shown_value_and_a_setting_without_a_value_is_not() {
        let earlier = initial().set("datestyle", Some("ISO"), &initial()).unwrap().set("app.gone", Some("1"), &initial()).unwrap();
        assert!(earlier.changed_from(&earlier).is_empty());
        let now = earlier.clone().set("statement_timeout", Some("5s"), &initial()).unwrap()
            .set("datestyle", Some("ISO, DMY"), &initial()).unwrap().set("app.gone", None, &initial()).unwrap();
        assert_eq!(now.changed_from(&earlier), [("statement_timeout".into(), "5s".into()), ("datestyle".into(), "ISO, DMY".into())]);
    }

    #[test]
    fn a_commit_reports_only_displayed_changes_and_preserves_a_concurrent_setting() {
        let began = initial().set("app.mode", Some("old"), &initial()).unwrap();
        let ended = began.clone()
            .set("app.mode", Some("new"), &began).unwrap()
            .set(known::READ_ONLY, Some("yes"), &began).unwrap();
        let session = began.clone().with_application_name(Some("client".into()));
        let after = session.clone().with_changes(&began, &ended);
        assert_eq!(after.application_name(), Some("client"));
        assert_eq!(after.changed_from(&session), [
            (known::READ_ONLY.into(), "on".into()), ("app.mode".into(), "new".into()),
        ]);
        assert!(after.clone().with_changes(&began, &ended).changed_from(&after).is_empty());
        assert_eq!(after.told("app.mode", "given".into()), "given");
        assert_eq!(after.told(known::READ_ONLY, "yes".into()), "on");
        assert_eq!(initial().told(known::READ_ONLY, "no".into()), "off");
    }

    #[test]
    fn a_committed_transaction_changes_only_the_settings_that_it_set() {
        let began = initial().set("datestyle", Some("ISO"), &initial()).unwrap();
        let ended = began.clone().set("search_path", Some("app"), &began).unwrap().set("datestyle", None, &initial()).unwrap();
        let meanwhile = began.clone().with_default_access(Some(AccessMode::ReadOnly)).set("extra_float_digits", Some("3"), &began).unwrap();
        let after = meanwhile.clone().with_changes(&began, &ended);
        assert_eq!((after.default_access(), after.user_guc("extra_float_digits")), (Some(AccessMode::ReadOnly), Some("3")), "set by the session meanwhile");
        assert_eq!((after.search_path(), after.user_guc("datestyle")), (&["app".to_owned()][..], None));
        assert_eq!(meanwhile.clone().with_changes(&began, &began), meanwhile);
    }

    #[test]
    fn statement_timeout_parses_postgres_units_and_refuses_anything_else() {
        assert_eq!(parse_statement_timeout("250").unwrap(), Some(Duration::from_millis(250)));
        assert_eq!(parse_statement_timeout("2min").unwrap(), Some(Duration::from_secs(120)));
        assert_eq!(parse_statement_timeout("1500us").unwrap(), Some(Duration::from_micros(1500)));
        assert_eq!(parse_statement_timeout("0").unwrap(), None);
        for refused in ["", "-1", "5 parsecs", "1.5s", "s"] {
            assert_eq!(parse_statement_timeout(refused).unwrap_err().kind, Kind::Incorrect(IncorrectKind::Invalid), "{refused}");
        }
        assert_eq!(render_statement_timeout(Some(Duration::from_millis(1500))), "1500ms");
        assert_eq!(render_statement_timeout(Some(Duration::from_secs(7200))), "2h");
        assert_eq!(render_statement_timeout(Some(Duration::from_secs(86_400))), "1d");
        assert_eq!(render_statement_timeout(Some(Duration::from_secs(60))), "1min");
        assert_eq!(render_statement_timeout(Some(Duration::from_nanos(500))), "1us");
    }

    #[test]
    fn timeout_rounding_and_overflow_never_disable_a_positive_limit() {
        for nanos in [1, 999, 1_000, 1_001, 999_999_999] {
            let text = render_statement_timeout(Some(Duration::from_nanos(nanos)));
            assert_eq!(parse_statement_timeout(&text).unwrap(), Some(Duration::from_micros(nanos.div_ceil(1_000))));
        }
        let max = u64::MAX;
        assert_eq!(parse_statement_timeout(&format!("{max}us")).unwrap(), Some(Duration::from_micros(max)));
        assert_eq!(parse_statement_timeout(&format!("{max}ms")).unwrap_err().code, INVALID_SETTING);
    }

    #[test]
    fn opening_replacing_and_decoding_agree_on_exactly_zero() {
        for (seconds, nanos) in [(0, 0), (0, 1), (1, 0), (1, 999_999_999)] {
            let duration = Duration::new(seconds, nanos);
            let expected = (duration != Duration::ZERO).then_some(duration);
            let opened = SessionSettings::new("app", "UTC", Some(duration)).unwrap();
            let update = SettingsUpdate::default()
                .with_timeout_parts(i64::try_from(seconds).unwrap(), i32::try_from(nanos).unwrap()).unwrap();
            assert_eq!(opened.statement_timeout(), expected);
            assert_eq!(initial().with_statement_timeout(Some(duration)).statement_timeout(), expected);
            assert_eq!(initial().applying(update, None).unwrap().statement_timeout(), expected);
        }
    }

    #[test]
    fn wire_timeouts_refuse_carry_and_accept_the_last_nanosecond() {
        let stated = |nanos| SettingsUpdate::default().with_timeout_parts(0, nanos);
        let initial = initial();
        assert_eq!(initial.applying(stated(0).unwrap(), None).unwrap().statement_timeout(), None);
        assert_eq!(initial.applying(stated(999_999_999).unwrap(), None).unwrap().statement_timeout(), Some(Duration::from_nanos(999_999_999)));
        for nanos in [-1, 1_000_000_000] {
            assert_eq!(stated(nanos).unwrap_err().code, INVALID_SETTING);
        }
    }

    #[test]
    fn discard_all_keeps_only_the_database_and_application_name() {
        let initial = initial();
        let set = initial.clone().with_database("other").with_application_name(Some("psql".into()))
            .with_clock(SessionClock::Fixed(Timestamp(7).into())).with_default_access(Some(AccessMode::ReadOnly))
            .set("statement_timeout", Some("1s"), &initial).unwrap()
            .set("datestyle", Some("ISO"), &initial).unwrap();
        let discarded = set.discarded(&initial);
        assert_eq!(discarded.database(), "other");
        assert_eq!(discarded.application_name(), Some("psql"));
        assert_eq!(discarded.clock(), SessionClock::Live);
        assert_eq!(discarded.default_access(), None);
        assert_eq!(discarded.statement_timeout(), Some(Duration::from_secs(30)));
        assert_eq!(discarded.user_guc("datestyle"), None);
    }

    #[test]
    fn a_settings_update_replaces_only_the_fields_it_states() {
        let initial = initial();
        let update = SettingsUpdate {
            timezone: Some("Europe/Paris".into()),
            statement_timeout: Some(Duration::from_secs(2)),
            default_read_only: Some(true),
            user_gucs: [("datestyle".to_owned(), "ISO".to_owned())].into(),
            ..Default::default()
        };
        let next = initial.applying(update, Some("other".into())).unwrap();
        assert_eq!(next.database(), "other");
        assert_eq!(next.timezone(), "Europe/Paris");
        assert_eq!(next.statement_timeout(), Some(Duration::from_secs(2)));
        assert_eq!(next.default_access(), Some(AccessMode::ReadOnly));
        assert_eq!(next.user_guc("datestyle"), Some("ISO"));
        assert_eq!(next.search_path(), initial.search_path());
        assert!(SettingsUpdate::default().with_timeout_parts(-1, 0).is_err());
    }

    #[test]
    fn a_settings_update_refuses_a_malformed_clock_and_a_typed_name_among_the_user_gucs() {
        let initial = initial();
        let clock = |seconds, nanos| SettingsUpdate::default().with_clock_parts(seconds, nanos);
        assert_eq!(initial.applying(clock(-1, 999_999_000).unwrap(), None).unwrap().clock(), SessionClock::Fixed(Timestamp(-1).into()));
        for (seconds, nanos) in [(0, -1), (0, 1_000_000_000), (i64::MAX, 0)] {
            assert_eq!(clock(seconds, nanos).unwrap_err().code, INVALID_SETTING);
        }
        let given = |gucs: &[(&str, &str)]| SettingsUpdate {
            user_gucs: gucs.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect(), ..Default::default()
        };
        for name in TYPED {
            for name in [name.to_owned(), name.to_ascii_uppercase()] {
                assert_eq!(initial.applying(given(&[(name.as_str(), "5s")]), None).unwrap_err().code, INVALID_SETTING, "{name}");
            }
        }
        assert_eq!(initial.applying(given(&[("DateStyle", "ISO")]), None).unwrap().show("datestyle").as_deref(), Some("ISO"));
        assert_eq!(initial.applying(given(&[("App.One", "1"), ("app.one", "2")]), None).unwrap_err().code, INVALID_SETTING);
        let unnamed = SettingsUpdate { search_path: vec![String::new(), "app".into()], ..Default::default() };
        assert_eq!(initial.applying(unnamed, None).unwrap_err().code, INVALID_SETTING);
    }
}
