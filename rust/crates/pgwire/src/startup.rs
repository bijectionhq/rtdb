//! Typed PostgreSQL startup parameter parsing (`PgStartup`).
//!
//! Parses PostgreSQL's `options` grammar once (`-c key=value` / `--key=value` with backslash escapes),
//! normalizes `rtdb.capability_chain` (top-level or in `options`) into `capability_chain`,
//! refuses duplicates or any unknown `rtdb.*` parameter with `IncorrectKind::ProtocolViolation`,
//! and never stores `rtdb.capability_chain` or `rtdb.require_installation` as a GUC.

use std::collections::BTreeMap;

use base64::{Engine as _, engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD}};
use rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES;
use rtdb_value::error::Result;
use zeroize::Zeroizing;

use crate::error::protocol;

/// Startup setting name for carrying a base64url-encoded capability chain (N-7).
pub const CAPABILITY_CHAIN_PARAMETER: &str = "rtdb.capability_chain";
/// Startup setting name for narrowing the expected deployment installation.
pub const REQUIRE_INSTALLATION_PARAMETER: &str = "rtdb.require_installation";

/// Typed client startup parameters extracted once from the PostgreSQL StartupMessage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgStartup {
    pub user: Option<String>,
    pub database: String,
    pub application_name: Option<String>,
    /// Opaque user GUCs (lowercased keys). Never holds `rtdb.capability_chain` or any `rtdb.*` key.
    pub opaque_gucs: BTreeMap<String, String>,
    pub require_installation: Option<String>,
    pub capability_chain: Option<Zeroizing<Vec<u8>>>,
}

impl PgStartup {
    /// Parses a raw PostgreSQL startup parameter map into a typed [`PgStartup`].
    pub fn parse(raw: &BTreeMap<String, String>) -> Result<Self> {
        let mut user = None;
        let mut database = None;
        let mut application_name = None;
        let mut require_installation = None;
        let mut capability_chain_text: Option<String> = None;
        let mut opaque_gucs = BTreeMap::new();
        let mut raw_options: Option<&str> = None;

        for (key, value) in raw {
            let lower = key.to_ascii_lowercase();
            match lower.as_str() {
                "user" => user = Some(value.clone()),
                "database" => database = Some(value.clone()),
                "application_name" => application_name = Some(value.clone()),
                "options" => raw_options = Some(value.as_str()),
                k if k == CAPABILITY_CHAIN_PARAMETER => {
                    if capability_chain_text.replace(value.clone()).is_some() {
                        return Err(protocol("Duplicate rtdb.capability_chain startup parameter"));
                    }
                }
                k if k == REQUIRE_INSTALLATION_PARAMETER => {
                    if require_installation.replace(value.clone()).is_some() {
                        return Err(protocol("Duplicate rtdb.require_installation startup parameter"));
                    }
                }
                k if k.starts_with("rtdb.") => {
                    return Err(protocol(format!("Unknown rtdb.* startup parameter: {key}")));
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
                    k if k == CAPABILITY_CHAIN_PARAMETER => {
                        if capability_chain_text.replace(value).is_some() {
                            return Err(protocol("Duplicate rtdb.capability_chain startup parameter"));
                        }
                    }
                    k if k == REQUIRE_INSTALLATION_PARAMETER => {
                        if require_installation.replace(value).is_some() {
                            return Err(protocol("Duplicate rtdb.require_installation startup parameter"));
                        }
                    }
                    k if k.starts_with("rtdb.") => {
                        return Err(protocol(format!("Unknown rtdb.* startup parameter in options: {key}")));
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

        let capability_chain = match capability_chain_text {
            Some(text) => Some(decode_capability_chain(&text)?),
            None => None,
        };

        Ok(Self {
            user,
            database: database.unwrap_or_else(|| rtdb_domain::names::DEFAULT_DATABASE.to_owned()),
            application_name,
            opaque_gucs,
            require_installation,
            capability_chain,
        })
    }
}

fn decode_capability_chain(encoded: &str) -> Result<Zeroizing<Vec<u8>>> {
    if encoded.is_empty() || encoded.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(protocol("Invalid rtdb.capability_chain length"));
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded)
        .or_else(|_| URL_SAFE.decode(encoded))
        .map_err(|_| protocol("Malformed base64url rtdb.capability_chain"))?;
    if bytes.is_empty() {
        return Err(protocol("Empty rtdb.capability_chain"));
    }
    Ok(Zeroizing::new(bytes))
}

/// Splits PostgreSQL's `options` startup parameter per `pg_split_opts`:
/// tokens are separated by ASCII whitespace, `\` escapes the next character,
/// and settings are passed as `-c key=value`, `-c key value` or `--key=value`.
pub fn parse_pg_options(input: &str) -> Result<Vec<(String, String)>> {
    let tokens = split_pg_option_tokens(input)?;
    let mut settings = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        let token = &tokens[index];
        if token == "-c" {
            index += 1;
            let Some(assignment) = tokens.get(index) else {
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
        index += 1;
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
    use super::*;
    use rtdb_value::error::{IncorrectKind, Kind};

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
        assert!(parsed.capability_chain.is_none());
    }

    #[test]
    fn normalizes_capability_chain_from_top_level_or_options_and_never_exposes_as_guc() {
        let chain_bytes = b"sample-chain-bytes";
        let encoded = URL_SAFE_NO_PAD.encode(chain_bytes);

        let mut top = BTreeMap::new();
        top.insert(CAPABILITY_CHAIN_PARAMETER.into(), encoded.clone());
        let parsed = PgStartup::parse(&top).unwrap();
        assert_eq!(parsed.capability_chain.as_ref().map(|chain| chain.as_slice()), Some(chain_bytes.as_slice()));
        assert!(!parsed.opaque_gucs.contains_key(CAPABILITY_CHAIN_PARAMETER));

        let mut via_options = BTreeMap::new();
        via_options.insert("options".into(), format!("-c {CAPABILITY_CHAIN_PARAMETER}={encoded}"));
        let parsed = PgStartup::parse(&via_options).unwrap();
        assert_eq!(parsed.capability_chain.as_ref().map(|chain| chain.as_slice()), Some(chain_bytes.as_slice()));
        assert!(!parsed.opaque_gucs.contains_key(CAPABILITY_CHAIN_PARAMETER));
    }

    #[test]
    fn refuses_duplicate_capability_chain_and_any_unknown_rtdb_parameter() {
        let encoded = URL_SAFE_NO_PAD.encode(b"chain");
        let mut duplicate = BTreeMap::new();
        duplicate.insert(CAPABILITY_CHAIN_PARAMETER.into(), encoded.clone());
        duplicate.insert("options".into(), format!("--{CAPABILITY_CHAIN_PARAMETER}={encoded}"));
        let err = PgStartup::parse(&duplicate).unwrap_err();
        assert_eq!(err.kind, Kind::Incorrect(IncorrectKind::ProtocolViolation));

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
            let err = PgStartup::parse(&raw).unwrap_err();
            assert_eq!(err.kind, Kind::Incorrect(IncorrectKind::ProtocolViolation), "{retired}");
        }
    }

    #[test]
    fn parses_require_installation_and_excludes_it_from_opaque_gucs() {
        let mut raw = BTreeMap::new();
        raw.insert(REQUIRE_INSTALLATION_PARAMETER.into(), "install-1".into());
        let parsed = PgStartup::parse(&raw).unwrap();
        assert_eq!(parsed.require_installation.as_deref(), Some("install-1"));
        assert!(!parsed.opaque_gucs.contains_key(REQUIRE_INSTALLATION_PARAMETER));
    }
}
