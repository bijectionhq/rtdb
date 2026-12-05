use rtdb_value::error::{Anomaly, Result};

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
