use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// A reference to a typed credential kept in the storage domain's key home (`SecretVault`).
/// Names the secret and never carries secret material, so folds, checkpoints and fork children
/// carry no secret.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn new(key_home_name: impl Into<String>) -> Result<Self> {
        let name = key_home_name.into();
        if name.is_empty() || name.contains('/') || name.chars().any(char::is_control) {
            return Err(Anomaly::incorrect(
                "rtdb/source-credential",
                "A source credential reference names a single non-empty key-home entry",
            ));
        }
        Ok(Self(name))
    }

    pub fn key_home_name(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for CredentialRef {
    type Error = Anomaly;

    fn try_from(value: String) -> Result<Self> {
        Self::new(value)
    }
}

impl From<CredentialRef> for String {
    fn from(value: CredentialRef) -> Self {
        value.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_ref_rejects_empty_nested_and_control_names() {
        assert_eq!(CredentialRef::new("orders-pg").unwrap().key_home_name(), "orders-pg");
        for bad in ["", "a/b", "cred\n1", "cred\0"] {
            assert_eq!(CredentialRef::new(bad).unwrap_err().code, "rtdb/source-credential");
        }
    }
}
