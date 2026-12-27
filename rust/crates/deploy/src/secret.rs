//! Secret references (Pass O §2, §3.3, N18): [`SecretRef::File`] and [`SecretRef::Env`] are the only configuration
//! values that may read from outside the document, resolved against an explicit [`Environment`] map into an opaque
//! [`Secret`]. Nothing else in configuration reads the process environment.

use std::collections::BTreeMap;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

use rtdb_auth::Secret;
use rtdb_deploy_config::secret::{SecretRef, SecretVisitor, file_value, invalid};
use rtdb_value::error::{Anomaly, Result};
use serde_yaml::Value as Yaml;
use zeroize::Zeroizing;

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

impl SecretVisitor for Environment {
    fn visit(&self, reference: &SecretRef, field: &mut Yaml) -> Result<()> {
        *field = Yaml::String(self.resolve(reference)?.expose().to_owned());
        Ok(())
    }
}

impl Environment {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret> {
        match reference {
            SecretRef::Env(name) => variable(name, self),
            SecretRef::File(path) => file(path),
        }
    }
}

fn variable(name: &str, environment: &Environment) -> Result<Secret> {
    if name.trim().is_empty() {
        return Err(invalid("SecretRef::Env requires a non-empty variable name"));
    }
    let value = environment.get(name).ok_or_else(|| invalid(format!("Secret environment variable '{name}' is not set")))?;
    Ok(Secret::new(value))
}

pub(crate) fn file(path: &Path) -> Result<Secret> {
    if !step::names_something(path.as_os_str().len()) {
        return Err(invalid("SecretRef::File requires a non-empty path"));
    }
    let raw = Zeroizing::new(std::fs::read_to_string(path).map_err(|error| {
        Anomaly::from_code(crate::errors::SECRET_FILE_UNREADABLE, format!("Secret file {}: {error}", path.display()))
    })?);
    // What is cut off is ASCII, so the cut lies between two characters.
    Ok(Secret::new(file_value(&raw)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_ref_resolves_env_and_file_and_refuses_missing() {
        let mut map = BTreeMap::new();
        map.insert("RTDB_ROOT_PW".into(), "hunter2".into());
        let env = Environment::from_map(map);

        assert_eq!(env.resolve(&SecretRef::Env("RTDB_ROOT_PW".into())).unwrap().expose(), "hunter2");
        assert_eq!(Environment::empty().resolve(&SecretRef::Env("RTDB_ROOT_PW".into())).unwrap_err().code, rtdb_deploy_config::secret::INVALID_SECRET_REF);
        assert_eq!(env.resolve(&SecretRef::Env("".into())).unwrap_err().code, rtdb_deploy_config::secret::INVALID_SECRET_REF);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secret.txt");
        std::fs::write(&file, "from-file\n").unwrap();
        assert_eq!(Environment::empty().resolve(&SecretRef::File(file.clone())).unwrap().expose(), "from-file");
        for (raw, secret) in [("a\r\n", "a"), ("a\n\n", "a\n"), ("a\r", "a\r"), ("é", "é"), ("\n", ""), ("", "")] {
            std::fs::write(&file, raw).unwrap();
            assert_eq!(Environment::empty().resolve(&SecretRef::File(file.clone())).unwrap().expose(), secret, "{raw:?}");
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
            assert_eq!(read(text).unwrap_err().code, rtdb_deploy_config::secret::INVALID_SECRET_REF, "{text}");
        }
    }
}
