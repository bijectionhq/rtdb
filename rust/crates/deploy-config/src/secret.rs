//! Secret positions in process YAML. Only the caller decides how to read a referenced value.

use std::path::PathBuf;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use serde::Deserialize;
use serde_yaml::{Mapping, Value as Yaml, value::TaggedValue};

#[path = "secret_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod secret_step;

use secret_step::{self as step, Source};

pub const INVALID_SECRET_REF: Code = Code::new("rtdb.deploy/secret-ref", Kind::Incorrect(IncorrectKind::Invalid));

/// The consumer of each explicitly declared reference in a secret field.
pub trait SecretVisitor {
    fn visit(&self, reference: &SecretRef, field: &mut Yaml) -> Result<()>;
}

/// The only configuration value that may reference external secret material: a file path or a variable in the
/// caller-supplied environment.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum SecretRef {
    /// Reads the secret from the UTF-8 file at this path (stripping one trailing line ending).
    File(PathBuf),
    /// Reads the secret from this variable name in the explicit environment map.
    Env(String),
}

impl SecretRef {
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
        if !step::names_something(name.trim().len()) {
            return Err(invalid(expected));
        }
        Ok(match source {
            Source::Env => Self::Env(name),
            Source::File => Self::File(PathBuf::from(name)),
        })
    }
}

const NO_REFERENCE: &str = "A secret field must be a string, !Env/!File, or {env}/{file} SecretRef";

/// A tag is written with one exclamation mark, whether or not it was read with one.
fn tagged_source(tagged: &TaggedValue) -> Option<Source> { step::tagged_source(tagged.tag.to_string().as_bytes()) }

/// Visits [`SecretRef`] values ONLY in the secret fields of an `engine` YAML mapping (`authn` password and
/// clientSecret), and refuses `!Env` or `!File` tags on every non-secret field.
pub fn visit_engine_secrets(engine: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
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
            "authn" => visit_authn(value, visitor)?,
            other => reject_secret_tags(value, other)?,
        }
    }
    Ok(())
}

pub fn visit_authn(value: &mut Yaml, visitor: &impl SecretVisitor) -> Result<()> {
    let Yaml::Tagged(tagged) = value else {
        return reject_secret_tags(value, "authn");
    };
    match tagged.tag.to_string().as_str() {
        "!SingleRootUser" => visit_mapping_secrets(&mut tagged.value, "authn", &["password"], visitor),
        "!OpenIdConnect" => visit_mapping_secrets(&mut tagged.value, "authn", &["clientSecret"], visitor),
        _ => reject_secret_tags(&tagged.value, "authn"),
    }
}

fn visit_mapping_secrets(
    value: &mut Yaml,
    prefix: &str,
    secret_fields: &[&str],
    visitor: &impl SecretVisitor,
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
                visitor.visit(&secret_ref, entry)?;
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

pub fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(INVALID_SECRET_REF, message)
}

/// Returns the secret text without one trailing line ending.
pub fn file_value(raw: &str) -> &str {
    raw.split_at(step::secret_length(raw.as_bytes())).0
}
