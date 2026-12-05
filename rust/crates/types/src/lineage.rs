//! Database identity, root digests and register-safe names.

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
/// Maximum byte length of the opaque caller label on a database drop.
pub const MAX_DROP_CALLER_LABEL_BYTES: usize = 256;

/// A fork ancestor, and the position through which this database id's history is the ancestor's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ancestor {
    pub database_id: [u8; 16],
    pub forked_at: u64,
}

/// A database name: non-empty, at most 255 bytes, no control characters, and no `#` or `/`, which register keys
/// use as separators.
pub fn validate_deployment_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) || name.contains('#') || name.contains('/') {
        return Err(Anomaly::incorrect("rtdb.multi/configuration", "Invalid deployment name"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_refuse_register_separators() {
        assert!(validate_deployment_name("orders").is_ok());
        for name in ["", "a/b", "a#b", "a\nb"] {
            assert!(validate_deployment_name(name).is_err(), "{name:?}");
        }
    }
}
