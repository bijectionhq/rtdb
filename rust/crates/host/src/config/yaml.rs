//! The YAML reader node configuration decodes with: a mapping's fields taken one by one, so a leftover key is refused.
//! A node's engine settings enter as a parsed [`Yaml`] value ([`super::NodeConfiguration::from_engine`]).

#[path = "yaml_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod yaml_step;

use std::collections::BTreeMap;

use rtdb_value::error::Result;
pub use serde_yaml::Value as Yaml;

use super::invalid;

pub fn parse_yaml(text: &str) -> Result<Yaml> {
    serde_yaml::from_str(text).map_err(|error| invalid(format!("Invalid YAML: {error}")))
}

/// Resolves `!Env` values recursively while preserving provider tags and mapping keys.
/// The supplied lookup returns `None` for an unset environment variable.
pub(crate) fn resolve_env_vars(value: &mut Yaml, lookup: &impl Fn(&str) -> Option<String>) -> Result<()> {
    match value {
        Yaml::Tagged(tagged) if tagged.tag == "Env" => {
            let name = scalar_string(&tagged.value, "!Env")?;
            let resolved = lookup(&name).ok_or_else(|| invalid(format!("Environment variable '{name}' not found")))?;
            *value = Yaml::String(resolved);
        }
        Yaml::Tagged(tagged) => resolve_env_vars(&mut tagged.value, lookup)?,
        Yaml::Sequence(values) => for value in values { resolve_env_vars(value, lookup)?; },
        Yaml::Mapping(values) => for (_, value) in values { resolve_env_vars(value, lookup)?; },
        _ => (),
    }
    Ok(())
}

pub(crate) struct YamlFields { fields: BTreeMap<String, Yaml>, context: String }
impl YamlFields {
    pub(crate) fn into_entries(self) -> BTreeMap<String, Yaml> { self.fields }
    pub(crate) fn new(value: Yaml, context: impl Into<String>) -> Result<Self> {
        let context = context.into();
        Self::mapping(value, context, false)
    }

    fn mapping(value: Yaml, context: String, tagged: bool) -> Result<Self> {
        let null = value == Yaml::Null;
        if !yaml_step::mapping_allowed(matches!(value, Yaml::Mapping(_)), tagged, null) {
            return Err(invalid(format!("{context} must be a mapping")));
        }
        let mapping = match value {
            Yaml::Mapping(mapping) => mapping,
            _ => Default::default(),
        };
        let mut fields = BTreeMap::new();
        for (key, value) in mapping {
            let key = scalar_string(&key, &context)?;
            if !yaml_step::fresh(fields.insert(key.clone(), value).is_some()) { return Err(invalid(format!("Duplicate field '{key}' in {context}"))); }
        }
        Ok(Self { fields, context })
    }
    pub(crate) fn tagged(value: Yaml, context: &str) -> Result<(String, Self)> {
        let Yaml::Tagged(tagged) = value else { return Err(invalid(format!("{context} requires a configuration tag"))); };
        let tag = tagged.tag.to_string();
        Ok((tag, Self::mapping(tagged.value, context.into(), true)?))
    }
    fn remove(&mut self, key: &str, nullable: bool) -> Option<Yaml> {
        self.fields.remove(key).filter(|value| yaml_step::retain_field(nullable, value == &Yaml::Null))
    }
    pub(crate) fn take(&mut self, key: &str) -> Option<Yaml> { self.remove(key, false) }
    pub(crate) fn take_nullable(&mut self, key: &str) -> Option<Yaml> { self.remove(key, true) }
    pub(crate) fn require(&mut self, key: &str) -> Result<Yaml> { self.take(key).ok_or_else(|| invalid(format!("Missing '{key}' in {}", self.context))) }
    pub(crate) fn string(&mut self, key: &str) -> Result<Option<String>> { self.take(key).map(|value| scalar_string(&value, key)).transpose() }
    pub(crate) fn nullable_string(&mut self, key: &str) -> Result<Option<String>> { self.take_nullable(key).map(|value| scalar_string(&value, key)).transpose() }
    pub(crate) fn required_string(&mut self, key: &str) -> Result<String> { scalar_string(&self.require(key)?, key) }
    pub(crate) fn integer(&mut self, key: &str) -> Result<Option<i32>> {
        self.string(key)?.map(|value| {
            value.parse::<i64>().ok().and_then(|number| yaml_step::integer(number))
                .ok_or_else(|| invalid(format!("'{key}' must be a 32-bit integer")))
        }).transpose()
    }
    pub(crate) fn boolean(&mut self, key: &str) -> Result<Option<bool>> {
        self.string(key)?.map(|value| {
            yaml_step::boolean(value == "true", value == "false")
                .ok_or_else(|| invalid(format!("'{key}' must be a boolean")))
        }).transpose()
    }
    pub(crate) fn sequence(&mut self, key: &str) -> Result<Option<Vec<Yaml>>> {
        self.take(key).map(|value| match value { Yaml::Sequence(values) => Ok(values), _ => Err(invalid(format!("'{key}' must be a sequence"))) }).transpose()
    }
    pub(crate) fn finish(self) -> Result<()> {
        if let Some(key) = self.fields.keys().next() { return Err(invalid(format!("Unknown field '{key}' in {}", self.context))); }
        Ok(())
    }
}

pub(crate) fn scalar_string(value: &Yaml, context: &str) -> Result<String> {
    match value {
        Yaml::String(value) => Ok(value.clone()),
        Yaml::Bool(value) => Ok(value.to_string()),
        Yaml::Number(value) => Ok(value.to_string()),
        _ => Err(invalid(format!("'{context}' must be a scalar"))),
    }
}
