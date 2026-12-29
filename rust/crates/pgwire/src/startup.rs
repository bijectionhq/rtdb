//! Typed PostgreSQL startup parameter parsing (`PgStartup`).
//!
//! Parses PostgreSQL's `options` grammar once (`-c key=value` / `--key=value` with backslash escapes),
//! extracts `rtdb.require_installation` (refusing duplicates with `rtdb_value::error::public::PROTOCOL_VIOLATION`
//! and never storing it as a GUC), and forwards all other startup parameters—including `rtdb.*` session GUCs
//! such as `rtdb.traffic_lane`—to `SessionSettings::set` (`session/src/settings/known.rs`) as the single owner.

use std::{collections::BTreeMap, sync::Arc};
use rtdb_auth::admission::ActorShare;
use rtdb_budget::memory::MemoryReservation;
use rtdb_session::{session::Session, settings::SessionSettings};
use rtdb_value::error::Result;
use tokio::{io::AsyncWrite, sync::OwnedSemaphorePermit};
use crate::{error::{Step, protocol}, wire::Writer};

pub(crate) struct Startup {
    pub parameters: BTreeMap<String, String>,
    pub _reservation: Arc<MemoryReservation>,
    /// The session's place among `maximum_connections`, held until the session closes.
    pub(crate) _place: OwnedSemaphorePermit,
    /// The principal's fair-share place among `maximum_connections`, held until the session closes.
    pub(crate) _share: ActorShare,
}

pub(crate) fn configure_startup(
    session: &mut Session,
    parameters: &BTreeMap<String, String>,
) -> Result<Vec<(String, String)>> {
    let mut announced = Vec::with_capacity(parameters.len() + 1);
    let preserve_application_name = session.state().settings().application_name().is_some();
    if !preserve_application_name && !parameters.contains_key("application_name") {
        session.state_mut().set_application_name("RTDB PGWire")?;
        announced.push(("application_name".into(), "RTDB PGWire".into()));
    }
    for (key, value) in parameters {
        match key.as_str() {
            "timezone" => {
                session.state_mut().set_timezone(value)?;
                announced.push(("TimeZone".into(), session.state().effective_timezone().to_owned()));
                continue;
            }
            "application_name" => {
                if !preserve_application_name {
                    session.state_mut().set_application_name(value.clone())?;
                }
                let current = session.state().settings().application_name().unwrap_or(value);
                announced.push(("application_name".into(), current.to_owned()));
                continue;
            }
            name if SessionSettings::is_fact(name) => session.state_mut().set_fact(name, value)?,
            _ => session.state_mut().set_parameter(key, Some(value.clone()))?,
        }
        let told = session.state().settings().told(key, value.clone());
        announced.push((display_parameter(key).to_owned(), wire_value(key, &told).to_owned()));
    }
    Ok(announced)
}

pub(crate) async fn apply_startup<W: AsyncWrite + Unpin>(
    session: &mut Session,
    parameters: &BTreeMap<String, String>,
    writer: &mut Writer<W>,
) -> Step<()> {
    for (name, value) in configure_startup(session, parameters)? {
        writer.parameter(&name, &value).await?;
    }
    Ok(())
}

pub(crate) fn display_parameter(key: &str) -> &str {
    match key {
        "timezone" => "TimeZone",
        "datestyle" => "DateStyle",
        "intervalstyle" => "IntervalStyle",
        key => key,
    }
}

/// The value of a setting as a client is told it. Strings always conform, whatever a client set.
pub(crate) fn wire_value<'a>(key: &str, value: &'a str) -> &'a str {
    if key == "standard_conforming_strings" { "on" } else { value }
}

/// Startup setting name for narrowing the expected deployment installation.
pub const REQUIRE_INSTALLATION_PARAMETER: &str = "rtdb.require_installation";

/// Typed client startup parameters extracted once from the PostgreSQL StartupMessage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgStartup {
    pub user: Option<String>,
    pub database: String,
    pub application_name: Option<String>,
    /// Startup session GUCs (lowercased keys) forwarded through `SessionSettings::set`.
    /// Never holds `rtdb.require_installation`.
    pub opaque_gucs: BTreeMap<String, String>,
    pub require_installation: Option<String>,
}

impl PgStartup {
    /// Parses a raw PostgreSQL startup parameter map into a typed [`PgStartup`].
    pub fn parse(raw: &BTreeMap<String, String>) -> Result<Self> {
        let mut user = None;
        let mut database = None;
        let mut application_name = None;
        let mut require_installation = None;
        let mut opaque_gucs = BTreeMap::new();
        let mut raw_options: Option<&str> = None;

        for (key, value) in raw {
            let lower = key.to_ascii_lowercase();
            match lower.as_str() {
                "user" => user = Some(value.clone()),
                "database" => database = Some(value.clone()),
                "application_name" => application_name = Some(value.clone()),
                "options" => raw_options = Some(value.as_str()),
                k if k == REQUIRE_INSTALLATION_PARAMETER => {
                    if require_installation.replace(value.clone()).is_some() {
                        return Err(protocol("Duplicate rtdb.require_installation startup parameter"));
                    }
                }
                _ => {
                    opaque_gucs.insert(lower, value.clone());
                }
            }
        }

        if let Some(options_str) = raw_options {
            for (key, value) in parse_pg_options(options_str)? {
                let lower = key.to_ascii_lowercase();
                match lower.as_str() {
                    k if k == REQUIRE_INSTALLATION_PARAMETER => {
                        if require_installation.replace(value).is_some() {
                            return Err(protocol("Duplicate rtdb.require_installation startup parameter"));
                        }
                    }
                    "application_name" => {
                        application_name = Some(value);
                    }
                    _ => {
                        opaque_gucs.insert(lower, value);
                    }
                }
            }
        }

        Ok(Self {
            user,
            database: database.unwrap_or_else(|| rtdb_domain::names::DEFAULT_DATABASE.to_owned()),
            application_name,
            opaque_gucs,
            require_installation,
        })
    }
}


/// Splits PostgreSQL's `options` startup parameter per `pg_split_opts`:
/// tokens are separated by ASCII whitespace, `\` escapes the next character,
/// and settings are passed as `-c key=value`, `-c key value` or `--key=value`.
pub fn parse_pg_options(input: &str) -> Result<Vec<(String, String)>> {
    let tokens = split_pg_option_tokens(input)?;
    let mut settings = Vec::new();
    let mut tokens = tokens.iter();
    while let Some(token) = tokens.next() {
        if token == "-c" {
            let Some(assignment) = tokens.next() else {
                return Err(protocol("Missing argument after -c in startup options"));
            };
            let (key, value) = split_assignment(assignment)?;
            settings.push((key, value));
        } else if let Some(rest) = token.strip_prefix("-c") {
            let (key, value) = split_assignment(rest)?;
            settings.push((key, value));
        } else if let Some(rest) = token.strip_prefix("--") {
            let (key, value) = split_assignment(rest)?;
            settings.push((key, value));
        } else {
            return Err(protocol(format!("Unsupported startup option token: {token}")));
        }
    }
    Ok(settings)
}

fn split_pg_option_tokens(input: &str) -> Result<Vec<String>> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut chars = input.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let Some(escaped) = chars.next() else {
                return Err(protocol("Trailing escape in startup options"));
            };
            current.push(escaped);
            in_token = true;
        } else if ch.is_ascii_whitespace() {
            if in_token {
                tokens.push(std::mem::take(&mut current));
                in_token = false;
            }
        } else {
            current.push(ch);
            in_token = true;
        }
    }
    if in_token {
        tokens.push(current);
    }
    Ok(tokens)
}

fn split_assignment(token: &str) -> Result<(String, String)> {
    let Some((key, value)) = token.split_once('=') else {
        return Err(protocol(format!("Startup option must be key=value: {token}")));
    };
    if key.is_empty() {
        return Err(protocol("Startup option key must be nonempty"));
    }
    Ok((key.to_owned(), value.to_owned()))
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;

    #[test]
    fn parses_top_level_and_pg_options_grammar_including_escapes() {
        let mut raw = BTreeMap::new();
        raw.insert("user".into(), "alice".into());
        raw.insert("database".into(), "app".into());
        raw.insert(
            "options".into(),
            r"-c search_path=my\ schema --timezone=Europe/London -capplication_name=worker\ 1".into(),
        );
        let parsed = PgStartup::parse(&raw).unwrap();
        assert_eq!(parsed.user.as_deref(), Some("alice"));
        assert_eq!(parsed.database, "app");
        assert_eq!(parsed.application_name.as_deref(), Some("worker 1"));
        assert_eq!(parsed.opaque_gucs.get("search_path").map(String::as_str), Some("my schema"));
        assert_eq!(parsed.opaque_gucs.get("timezone").map(String::as_str), Some("Europe/London"));
    }

    #[test]
    fn forwards_rtdb_gucs_to_session_settings_accepting_traffic_lane_and_refusing_unknown_ones() {
        use rtdb_session::settings::SessionSettings;

        let initial = SessionSettings::new("rtdb", "UTC", None).unwrap();

        // Top-level and options-encoded rtdb.traffic_lane are forwarded and accepted by SessionSettings::set.
        let mut top = BTreeMap::new();
        top.insert(rtdb_domain::traffic_lane::SETTING.into(), "bulk".into());
        let parsed = PgStartup::parse(&top).unwrap();
        assert_eq!(parsed.opaque_gucs.get(rtdb_domain::traffic_lane::SETTING).map(String::as_str), Some("bulk"));
        let applied = initial.clone().set(rtdb_domain::traffic_lane::SETTING, Some("bulk"), &initial).unwrap();
        assert_eq!(applied.show(rtdb_domain::traffic_lane::SETTING).as_deref(), Some("bulk"));

        let mut via_options = BTreeMap::new();
        via_options.insert("options".into(), format!("-c {}=background", rtdb_domain::traffic_lane::SETTING));
        let parsed = PgStartup::parse(&via_options).unwrap();
        assert_eq!(parsed.opaque_gucs.get(rtdb_domain::traffic_lane::SETTING).map(String::as_str), Some("background"));
        let applied = initial.clone().set(rtdb_domain::traffic_lane::SETTING, Some("background"), &initial).unwrap();
        assert_eq!(applied.show(rtdb_domain::traffic_lane::SETTING).as_deref(), Some("background"));

        // Invalid rtdb.traffic_lane value is rejected by SessionSettings::set.
        let err = initial.clone().set(rtdb_domain::traffic_lane::SETTING, Some("unknown-lane"), &initial).unwrap_err();
        assert_eq!(err.code, rtdb_session::errors::UNOBEYED_SETTING);

        // Unknown / retired rtdb.* settings are forwarded by PgStartup and refused by SessionSettings::set (SQLSTATE 08P01).
        for retired in [
            "rtdb.capability",
            "rtdb.checkpoint_stage",
            "rtdb.verified_installation",
            "rtdb.gateway_await_token",
            "rtdb.gateway_settings",
            "rtdb.unknown",
        ] {
            let mut raw = BTreeMap::new();
            raw.insert(retired.into(), "value".into());
            let parsed = PgStartup::parse(&raw).unwrap();
            let value = parsed.opaque_gucs.get(retired).expect("forwarded to SessionSettings");
            let err = initial.clone().set(retired, Some(value), &initial).unwrap_err();
            assert_eq!(err.code, rtdb_session::errors::UNKNOWN_SETTING, "{retired}");
            assert_eq!(crate::sqlstate::sqlstate(&err.code).as_str(), "08P01", "{retired}");
        }
    }

    #[test]
    fn parses_require_installation_and_refuses_duplicates() {
        let mut raw = BTreeMap::new();
        raw.insert(REQUIRE_INSTALLATION_PARAMETER.into(), "install-1".into());
        let parsed = PgStartup::parse(&raw).unwrap();
        assert_eq!(parsed.require_installation.as_deref(), Some("install-1"));
        assert!(!parsed.opaque_gucs.contains_key(REQUIRE_INSTALLATION_PARAMETER));

        raw.insert("options".into(), format!("--{REQUIRE_INSTALLATION_PARAMETER}=install-2"));
        let err = PgStartup::parse(&raw).unwrap_err();
        assert_eq!(err.code.detail, Some(public::PROTOCOL_VIOLATION));
    }
}
