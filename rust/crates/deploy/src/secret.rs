//! Secret references (Pass O §2, §3.3, N18): [`SecretRef::File`] and [`SecretRef::Env`] are the only configuration
//! values that may read from outside the document, resolved against an explicit [`Environment`] map into an opaque
//! [`Secret`]. Nothing else in configuration reads the process environment.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use rtdb_host::config::yaml::Yaml;
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;
use zeroize::Zeroizing;


/// An opaque secret string zeroized on drop and redacted from `Debug` output.
#[derive(Clone)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
    }

    pub fn expose(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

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

    /// The endpoint and presence flags needed to select the Azure managed identity transport.
    pub(crate) fn azure_managed_identity(&self) -> Self {
        let mut values = BTreeMap::new();
        if let Some(endpoint) = self.get("IDENTITY_ENDPOINT") {
            values.insert("IDENTITY_ENDPOINT".to_owned(), endpoint.to_owned());
        }
        for name in ["IDENTITY_SERVER_THUMBPRINT", "IMDS_ENDPOINT", "MSI_ENDPOINT", "MSI_SECRET", "IDENTITY_HEADER"] {
            if let Some(value) = self.get(name) {
                values.insert(name.to_owned(), if value.is_empty() { "" } else { "set" }.to_owned());
            }
        }
        Self(values)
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
            Self::Env(name) => {
                if name.trim().is_empty() {
                    return Err(invalid("SecretRef::Env requires a non-empty variable name"));
                }
                let value = environment
                    .get(name)
                    .ok_or_else(|| invalid(format!("Secret environment variable '{name}' is not set")))?;
                Ok(Secret::new(value))
            }
            Self::File(path) => {
                if path.as_os_str().is_empty() {
                    return Err(invalid("SecretRef::File requires a non-empty path"));
                }
                let raw = std::fs::read_to_string(path).map_err(|error| {
                    Anomaly::from_code(crate::errors::SECRET_FILE_UNREADABLE, format!("Secret file {}: {error}", path.display()))
                })?;
                let trimmed = raw.strip_suffix("\r\n").or_else(|| raw.strip_suffix('\n')).unwrap_or(&raw);
                Ok(Secret::new(trimmed))
            }
        }
    }

    /// Parses a YAML value in a secret position as a [`SecretRef`] (`!Env VAR`, `!File PATH`, `{env: VAR}`, or
    /// `{file: PATH}`). Plain strings and `null` return `Ok(None)`.
    pub fn from_yaml(value: &Yaml) -> Result<Option<Self>> {
        match value {
            Yaml::Null | Yaml::String(_) => Ok(None),
            Yaml::Tagged(tagged) if tagged.tag == "Env" => {
                let name = scalar(&tagged.value).ok_or_else(|| invalid("!Env expects a variable name"))?;
                Ok(Some(Self::Env(name)))
            }
            Yaml::Tagged(tagged) if tagged.tag == "File" => {
                let path = scalar(&tagged.value).ok_or_else(|| invalid("!File expects a file path"))?;
                Ok(Some(Self::File(PathBuf::from(path))))
            }
            Yaml::Mapping(entries) if entries.len() == 1 => {
                let (key, entry) = entries.iter().next().expect("len checked");
                match key.as_str() {
                    Some("env") => {
                        let name = scalar(entry).ok_or_else(|| invalid("SecretRef env expects a variable name"))?;
                        Ok(Some(Self::Env(name)))
                    }
                    Some("file") => {
                        let path = scalar(entry).ok_or_else(|| invalid("SecretRef file expects a file path"))?;
                        Ok(Some(Self::File(PathBuf::from(path))))
                    }
                    _ => Err(invalid("A secret mapping must be either {env: NAME} or {file: PATH}")),
                }
            }
            _ => Err(invalid("A secret field must be a string, !Env/!File, or {env}/{file} SecretRef")),
        }
    }
}

/// Resolves [`SecretRef`] values ONLY in the secret fields of an `engine` YAML mapping (`authn` password/clientSecret,
/// `!AzureMonitor` connectionString, and `!S3`/`!AzureBlob` remote credentials), and refuses `!Env` or `!File` tags on
/// every non-secret field.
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
            "modules" => resolve_modules(value, environment)?,
            "remotes" => resolve_remotes(value, environment)?,
            other => reject_secret_tags(value, other)?,
        }
    }
    Ok(())
}

fn resolve_authn(value: &mut Yaml, environment: &Environment) -> Result<()> {
    let Yaml::Tagged(tagged) = value else {
        return reject_secret_tags(value, "authn");
    };
    match tagged.tag.to_string().as_str() {
        "!SingleRootUser" => resolve_mapping_secrets(&mut tagged.value, "authn", &["password"], environment),
        "!OpenIdConnect" => resolve_mapping_secrets(&mut tagged.value, "authn", &["clientSecret"], environment),
        _ => reject_secret_tags(&tagged.value, "authn"),
    }
}

fn resolve_modules(value: &mut Yaml, environment: &Environment) -> Result<()> {
    let Yaml::Sequence(items) = value else {
        return reject_secret_tags(value, "modules");
    };
    for (index, item) in items.iter_mut().enumerate() {
        let path = format!("modules[{index}]");
        if let Yaml::Tagged(tagged) = item
            && tagged.tag == "AzureMonitor"
        {
            resolve_mapping_secrets(&mut tagged.value, &path, &["connectionString"], environment)?;
        } else {
            reject_secret_tags(item, &path)?;
        }
    }
    Ok(())
}

fn resolve_remotes(value: &mut Yaml, environment: &Environment) -> Result<()> {
    let Yaml::Mapping(remotes) = value else {
        return reject_secret_tags(value, "remotes");
    };
    for (alias, entry) in remotes.iter_mut() {
        let path = format!("remotes.{}", alias.as_str().unwrap_or("?"));
        if let Yaml::Tagged(tagged) = entry {
            match tagged.tag.to_string().as_str() {
                "!S3" => resolve_mapping_secrets(&mut tagged.value, &path, &["accessKey", "secretKey"], environment)?,
                "!AzureBlob" => resolve_mapping_secrets(&mut tagged.value, &path, &["connectionString", "storageAccountKey"], environment)?,
                _ => reject_secret_tags(&tagged.value, &path)?,
            }
        } else {
            reject_secret_tags(entry, &path)?;
        }
    }
    Ok(())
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
        Yaml::Tagged(tagged) if tagged.tag == "Env" || tagged.tag == "File" => Err(invalid(format!(
            "Only Secret fields may use SecretRef ({}); '{path}' is not a secret field",
            tagged.tag,
        ))),
        Yaml::Tagged(tagged) => reject_secret_tags(&tagged.value, path),
        Yaml::Sequence(items) => {
            for (index, item) in items.iter().enumerate() {
                reject_secret_tags(item, &format!("{path}[{index}]"))?;
            }
            Ok(())
        }
        Yaml::Mapping(entries) => {
            for (key, entry) in entries {
                let child = match key.as_str() {
                    Some(name) => format!("{path}.{name}"),
                    None => path.to_owned(),
                };
                reject_secret_tags(entry, &child)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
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

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECRET_REF, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_redacts_debug_output() {
        let secret = Secret::new("top-secret-token");
        assert_eq!(format!("{secret:?}"), "[REDACTED]");
        assert_eq!(secret.expose(), "top-secret-token");
    }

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
        assert_eq!(SecretRef::File(file).resolve(&Environment::empty()).unwrap().expose(), "from-file");
    }
}
