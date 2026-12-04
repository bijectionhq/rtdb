use serde::{Deserialize, Serialize};

use crate::{Anomaly, Result};

/// A reference to a credential kept in the storage domain's key home. It names the secret and never holds it, so a
/// fold, a checkpoint or a fork child carries no secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn new(key_home_name: impl Into<String>) -> Result<Self> {
        let name = key_home_name.into();
        if name.is_empty() {
            return Err(Anomaly::incorrect("rtdb/source-credential", "A source credential reference names a key-home entry"));
        }
        Ok(Self(name))
    }

    pub fn key_home_name(&self) -> &str { &self.0 }
}
