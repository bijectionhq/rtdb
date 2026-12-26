//! Secret references (Pass O §2, §3.3, N18): [`SecretRef::File`] and [`SecretRef::Env`] are the only configuration
//! values that may read from outside the document, resolved against an explicit [`Environment`] map into an opaque
//! [`Secret`]. Nothing else in configuration reads the process environment.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[path = "secret_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod secret_step;

use rtdb_auth::Secret;
use rtdb_host::config::yaml::Yaml;
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;
use serde_yaml::{Mapping, value::TaggedValue};
use zeroize::Zeroizing;

use secret_step::{self as step, Source};

/// An explicit environment map handed to the configuration decoder by the process root (`rtdb-cli`).
/// Tests pass [`Environment::empty`]; no library reads `std::env` ambiently.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Environment(BTreeMap<String, String>);

impl Environment {
    /// An empty environment map: every [`SecretRef::Env`] lookup is refused.
    pub fn empty() -> Self {
        Self(BTreeMap::new())
    }

    /// An explicit environment map from key-value pairs.
    pub fn from_map(values: BTreeMap<String, String>) -> Self {
        Self(values)
    }

    /// Captures the current process environment. Called only at the binary root (`rtdb-cli`).
    pub fn from_process() -> Self {
        Self(std::env::vars().collect())
    }

    /// Looks up `name` in this environment map.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
}

/// The only configuration value that may reference external secret material: a file path or a variable in the
/// caller-supplied [`Environment`].
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum SecretRef {
    /// Reads the secret from the UTF-8 file at this path (stripping one trailing line ending).
    File(PathBuf),
    /// Reads the secret from this variable name in the explicit [`Environment`] map.
    Env(String),
}

impl SecretRef {
    /// Resolves this secret reference against `environment` into an opaque [`Secret`].
    pub fn resolve(&self, environment: &Environment) -> Result<Secret> {
        match self {
            Self::Env(name) => variable(name, environment),
            Self::File(path) => file(path),
        }
    }

    /// Parses a YAML value in a secret position as a [`SecretRef`] (`!Env VAR`, `!File PATH`, `{env: VAR}`, or
    /// `{file: PATH}`). Plain strings and `null` return `Ok(None)`.
    pub fn from_yaml(value: &Yaml) -> Result<Option<Self>> {
        match value {
            Yaml::Null | Yaml::String(_) => Ok(None),
            Yaml::Tagged(tagged) => Self::from_tagged(tagged).map(Some),
            Yaml::Mapping(entries) if step::is_single(entries.len()) => Self::from_entry(entries).map(Some),
            _ => Err(invalid(NO_REFERENCE)),
        }
    }

    fn from_tagged(tagged: &TaggedValue) -> Result<Self> {
        match tagged_source(tagged) {
            Some(Source::Env) => Self::named(Source::Env, &tagged.value, "!Env expects a variable name"),
            Some(Source::File) => Self::named(Source::File, &tagged.value, "!File expects a file path"),
            None => Err(invalid(NO_REFERENCE)),
        }
    }

    /// The reference that the first entry of `{env: NAME}` or `{file: PATH}` spells.
    fn from_entry(entries: &Mapping) -> Result<Self> {
        let entry = entries.iter().next().and_then(|(key, entry)| Some((step::keyed_source(key.as_str()?.as_bytes())?, entry)));
        match entry {
            Some((Source::Env, entry)) => Self::named(Source::Env, entry, "SecretRef env expects a variable name"),
            Some((Source::File, entry)) => Self::named(Source::File, entry, "SecretRef file expects a file path"),
            None => Err(invalid("A secret mapping must be either {env: NAME} or {file: PATH}")),
        }
    }

    /// The reference to what `value` names in `source`. Anything but a scalar is refused with `expected`.
    fn named(source: Source, value: &Yaml, expected: &'static str) -> Result<Self> {
        let name = scalar(value).ok_or_else(|| invalid(expected))?;
        Ok(match source {
            Source::Env => Self::Env(name),
            Source::File => Self::File(PathBuf::from(name)),
        })
    }
}

const NO_REFERENCE: &str = "A secret field must be a string, !Env/!File, or {env}/{file} SecretRef";

fn variable(name: &str, environment: &Environment) -> Result<Secret> {
    if !step::names_something(name.trim().len()) {
        return Err(invalid("SecretRef::Env requires a non-empty variable name"));
    }
    let value = environment.get(name).ok_or_else(|| invalid(format!("Secret environment variable '{name}' is not set")))?;
    Ok(Secret::new(value))
}

fn file(path: &Path) -> Result<Secret> {
    if !step::names_something(path.as_os_str().len()) {
        return Err(invalid("SecretRef::File requires a non-empty path"));
    }
    let raw = Zeroizing::new(std::fs::read_to_string(path).map_err(|error| {
        Anomaly::from_code(crate::errors::SECRET_FILE_UNREADABLE, format!("Secret file {}: {error}", path.display()))
    })?);
    // What is cut off is ASCII, so the cut lies between two characters.
    Ok(Secret::new(raw.split_at(step::secret_length(raw.as_bytes())).0))
}

/// A tag is written with one exclamation mark, whether or not it was read with one.
fn tagged_source(tagged: &TaggedValue) -> Option<Source> { step::tagged_source(tagged.tag.to_string().as_bytes()) }

/// Resolves [`SecretRef`] values ONLY in the secret fields of an `engine` YAML mapping (`authn` password and
/// clientSecret), and refuses `!Env` or `!File` tags on every non-secret field.
pub(crate) fn resolve_engine_secrets(engine: &mut Yaml, environment: &Environment) -> Result<()> {
    if engine.is_null() {
        return Ok(());
    }
    let Yaml::Mapping(root) = engine else {
        return reject_secret_tags(engine, "engine");
    };
    for (key, value) in root.iter_mut() {
        let Some(name) = key.as_str() else {
            reject_secret_tags(value, "engine")?;
            continue;
        };
        match name {
            "authn" => resolve_authn(value, environment)?,
            other => reject_secret_tags(value, other)?,
        }
    }
    Ok(())
}

pub(crate) fn resolve_authn(value: &mut Yaml, environment: &Environment) -> Result<()> {
    let Yaml::Tagged(tagged) = value else {
        return reject_secret_tags(value, "authn");
    };
    match tagged.tag.to_string().as_str() {
        "!SingleRootUser" => resolve_mapping_secrets(&mut tagged.value, "authn", &["password"], environment),
        "!OpenIdConnect" => resolve_mapping_secrets(&mut tagged.value, "authn", &["clientSecret"], environment),
        _ => reject_secret_tags(&tagged.value, "authn"),
    }
}

fn resolve_mapping_secrets(
    value: &mut Yaml,
    prefix: &str,
    secret_fields: &[&str],
    environment: &Environment,
) -> Result<()> {
    let Yaml::Mapping(entries) = value else {
        return reject_secret_tags(value, prefix);
    };
    for (key, entry) in entries.iter_mut() {
        let Some(field) = key.as_str() else {
            reject_secret_tags(entry, prefix)?;
            continue;
        };
        if secret_fields.contains(&field) {
            if let Some(secret_ref) = SecretRef::from_yaml(entry)? {
                let resolved = secret_ref.resolve(environment)?;
                *entry = Yaml::String(resolved.expose().to_owned());
            }
        } else {
            reject_secret_tags(entry, &format!("{prefix}.{field}"))?;
        }
    }
    Ok(())
}

fn reject_secret_tags(value: &Yaml, path: &str) -> Result<()> {
    match value {
        Yaml::Tagged(tagged) => reject_tagged(tagged, path),
        Yaml::Sequence(items) => reject_items(items, path),
        Yaml::Mapping(entries) => reject_entries(entries, path),
        _ => Ok(()),
    }
}

fn reject_tagged(tagged: &TaggedValue, path: &str) -> Result<()> {
    if tagged_source(tagged).is_some() {
        return Err(invalid(format!(
            "Only Secret fields may use SecretRef ({}); '{path}' is not a secret field",
            tagged.tag,
        )));
    }
    reject_secret_tags(&tagged.value, path)
}

fn reject_items(items: &[Yaml], path: &str) -> Result<()> {
    for (index, item) in items.iter().enumerate() {
        reject_secret_tags(item, &format!("{path}[{index}]"))?;
    }
    Ok(())
}

fn reject_entries(entries: &Mapping, path: &str) -> Result<()> {
    for (key, entry) in entries {
        let child = match key.as_str() {
            Some(name) => format!("{path}.{name}"),
            None => path.to_owned(),
        };
        reject_secret_tags(entry, &child)?;
    }
    Ok(())
}

/// A scalar YAML value as text: a string, boolean or number.
fn scalar(value: &Yaml) -> Option<String> {
    match value {
        Yaml::String(value) => Some(value.clone()),
        Yaml::Bool(value) => Some(value.to_string()),
        Yaml::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECRET_REF, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_ref_resolves_env_and_file_and_refuses_missing() {
        let mut map = BTreeMap::new();
        map.insert("RTDB_ROOT_PW".into(), "hunter2".into());
        let env = Environment::from_map(map);

        assert_eq!(SecretRef::Env("RTDB_ROOT_PW".into()).resolve(&env).unwrap().expose(), "hunter2");
        assert_eq!(SecretRef::Env("RTDB_ROOT_PW".into()).resolve(&Environment::empty()).unwrap_err().code, crate::errors::INVALID_SECRET_REF);
        assert_eq!(SecretRef::Env("".into()).resolve(&env).unwrap_err().code, crate::errors::INVALID_SECRET_REF);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secret.txt");
        std::fs::write(&file, "from-file\n").unwrap();
        assert_eq!(SecretRef::File(file.clone()).resolve(&Environment::empty()).unwrap().expose(), "from-file");
        for (raw, secret) in [("a\r\n", "a"), ("a\n\n", "a\n"), ("a\r", "a\r"), ("é", "é"), ("\n", ""), ("", "")] {
            std::fs::write(&file, raw).unwrap();
            assert_eq!(SecretRef::File(file.clone()).resolve(&Environment::empty()).unwrap().expose(), secret, "{raw:?}");
        }
    }

    #[test]
    fn a_reference_is_spelled_as_a_tag_or_as_a_single_entry() {
        let read = |text: &str| SecretRef::from_yaml(&serde_yaml::from_str(text).unwrap());
        for text in ["!Env NAME", "env: NAME"] {
            assert_eq!(read(text).unwrap(), Some(SecretRef::Env("NAME".into())), "{text}");
        }
        for text in ["!File a/b", "file: a/b"] {
            assert_eq!(read(text).unwrap(), Some(SecretRef::File("a/b".into())), "{text}");
        }
        for text in ["plain", "null"] {
            assert_eq!(read(text).unwrap(), None, "{text}");
        }
        for text in ["!env NAME", "!Envs NAME", "Env: NAME", "{env: A, file: b}", "env: [A]", "[A]", "1"] {
            assert_eq!(read(text).unwrap_err().code, crate::errors::INVALID_SECRET_REF, "{text}");
        }
    }
}
