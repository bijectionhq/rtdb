use rtdb_format::config::{Yaml, YamlFields};
use rtdb_types::Result;

use super::{empty, invalid};

/// The placed Classic replication checkpoint setting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiCheckpointSettings {
    /// `deferred`: builds journal-bound checkpoints off the commit path.
    pub deferred: Option<bool>,
}

/// The variables that set the modes before they were configuration keys.
/// Deprecated: read only when the YAML leaves the key out.
const DEFERRED_SETTING: &str = "RTDB_MULTI_DEFERRED_CHECKPOINTS";

impl MultiCheckpointSettings {
    /// - Errors: an unknown key, a non-boolean value, or a deprecated variable
    ///   that is not `1`, `true`, `0`, `false` or empty.
    pub(crate) fn decode(value: Option<Yaml>, environment: &impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut fields = YamlFields::new(value.unwrap_or_else(empty), "multiCheckpoints")?;
        let deferred = fields.boolean("deferred")?;
        fields.finish()?;
        Ok(Self {
            deferred: match deferred {
                Some(deferred) => Some(deferred),
                None => deprecated_flag(DEFERRED_SETTING, environment)?,
            },
        })
    }
}

fn deprecated_flag(name: &str, environment: &impl Fn(&str) -> Option<String>) -> Result<Option<bool>> {
    let value = environment(name);
    let enabled = match value.as_deref() {
        None => None,
        Some("" | "0" | "false") => Some(false),
        Some("1" | "true") => Some(true),
        Some(_) => return Err(invalid(format!("{name} must be 1, true, 0 or false"))),
    };
    if value.is_some() {
        tracing::warn!(setting = name, "Deprecated: set the Multi checkpoint mode with the multiCheckpoints configuration key");
    }
    Ok(enabled)
}

#[cfg(test)]
mod tests {
    use rtdb_format::config::parse_yaml;

    use super::*;

    fn decode(yaml: &str, variables: &[(&str, &str)]) -> Result<MultiCheckpointSettings> {
        let environment = |name: &str| variables.iter().find(|(key, _)| *key == name).map(|(_, value)| (*value).to_owned());
        MultiCheckpointSettings::decode(Some(parse_yaml(yaml)?), &environment)
    }

    #[test]
    fn placed_classic_checkpoint_configuration_takes_precedence_over_the_environment() {
        assert_eq!(decode("{}", &[]).unwrap(), MultiCheckpointSettings::default());
        let settings = decode("{deferred: false}", &[(DEFERRED_SETTING, "1")]).unwrap();
        assert_eq!(settings, MultiCheckpointSettings { deferred: Some(false) });
        assert_eq!(decode("{}", &[(DEFERRED_SETTING, "1")]).unwrap().deferred, Some(true));
    }

    #[test]
    fn malformed_settings_are_refused() {
        assert!(decode("{deferred: maybe}", &[]).is_err());
        assert!(decode("{compressed: true}", &[]).is_err());
        assert!(decode("{}", &[(DEFERRED_SETTING, "yes")]).is_err());
    }
}
