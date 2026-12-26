use std::{cell::RefCell, fmt, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use super::yaml::{Yaml, resolve_env_vars};
use rtdb_value::error::{Anomaly, Result};
use serde::de::{self, DeserializeSeed, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor};
use serde_yaml::{Mapping, value::{Tag, TaggedValue}};
use zeroize::Zeroizing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bounded_step;

use super::{NodeConfiguration, invalid, reject_retired_compactor_setting};

pub struct EnvironmentValue { value: Zeroizing<String>, reservation: Arc<MemoryReservation> }
impl EnvironmentValue {
    /// Copies a borrowed environment value after reserving its parser and configuration expansion bound.
    pub fn copy(value: &str, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(bounded_step::environment_bound(value.len()).ok_or_else(oversized)?)?;
        Ok(Self { value: Zeroizing::new(value.to_owned()), reservation })
    }
}

/// Lookups reserve before copying their result; missing or non-Unicode variables return `None`.
pub trait ConfigurationEnvironment {
    fn lookup(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<Option<EnvironmentValue>>;
}

pub struct ParsedConfiguration {
    configuration: NodeConfiguration,
    warnings: Vec<String>,
    charges: Charges,
}
pub struct ParsedYamlDocument {
    value: Yaml,
    charges: Charges,
}
impl ParsedYamlDocument {
    /// Parses and expands YAML without constructing services; the document retains all parser charges.
    pub fn from_yaml(text: &str, environment: &impl ConfigurationEnvironment, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let charges = Charges::new(text, memory)?;
        let parsed = if text.trim().is_empty() { Ok(Yaml::Mapping(Mapping::new())) } else {
            Seed(&charges).deserialize(serde_yaml::Deserializer::from_str(text)).map_err(|error| invalid(format!("Invalid YAML: {error}")))
        };
        charges.check()?;
        let mut value = parsed?;
        reject_retired_compactor_setting(&value)?;
        let lookup = |name: &str| charges.environment(name, environment);
        let resolved = resolve_env_vars(&mut value, &lookup);
        charges.check()?;
        resolved?;
        Ok(Self { value, charges })
    }

    pub fn value(&self) -> &Yaml { &self.value }
    /// Returns the retained parser/configuration allocation bound in bytes, including environment expansions.
    pub fn allocation_bound(&self) -> usize { *self.charges.bytes.borrow() }

    /// The same environment must be supplied for implicit settings as for explicit `!Env` expansion.
    pub fn into_node_configuration(self, environment: &impl ConfigurationEnvironment, ingest: bool, wall: std::time::SystemTime) -> Result<ParsedConfiguration> {
        let configuration = NodeConfiguration::from_value(
            self.value, &|name| self.charges.environment(name, environment), ingest, wall,
        );
        self.charges.check()?;
        Ok(ParsedConfiguration { configuration: configuration?, warnings: Vec::new(), charges: self.charges })
    }
}
impl ParsedConfiguration {
    pub fn from_yaml(text: &str, environment: &impl ConfigurationEnvironment, memory: &Arc<MemoryBudget>, ingest: bool, wall: std::time::SystemTime) -> Result<Self> {
        ParsedYamlDocument::from_yaml(text, environment, memory)?.into_node_configuration(environment, ingest, wall)
    }

    pub fn configuration(&self) -> &NodeConfiguration { &self.configuration }
    /// Applies a caller-captured object-sort selection to this unopened runtime configuration.
    /// Returns the retained parser/configuration allocation bound in bytes, including environment expansions.
    pub fn allocation_bound(&self) -> usize { *self.charges.bytes.borrow() }
    pub fn warnings(&self) -> &[String] { &self.warnings }

    /// Transfers startup charges before the node allocates from its execution/cache split.
    /// Retain the returned lease until the configuration and all allocations derived from it have been dropped.
    pub fn into_execution(self, allocation_limit_bytes: usize) -> Result<(NodeConfiguration, Arc<MemoryBudget>, Arc<MemoryReservation>)> {
        let limit = self.configuration.node_options(allocation_limit_bytes)?.execution_memory_bytes;
        let memory = MemoryBudget::new(limit);
        let retained = memory.reserve(*self.charges.bytes.borrow())?;
        Ok((self.configuration, memory, retained))
    }
}

struct Charges {
    memory: Arc<MemoryBudget>,
    reservations: RefCell<Vec<Arc<MemoryReservation>>>,
    bytes: RefCell<usize>,
    failure: RefCell<Option<Anomaly>>,
}
impl Charges {
    fn new(text: &str, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let tag_prefix = text.lines().fold(0, |longest, line| {
            let directive = bounded_step::tag_directive(line.trim_start_matches('\u{feff}').as_bytes());
            bounded_step::longer_prefix(longest, line.len(), directive)
        });
        let tags = bounded_step::count_tags(text.as_bytes());
        let bound = bounded_step::document_bound(text.len(), tags, tag_prefix).ok_or_else(oversized)?;
        let reservation = memory.reserve(bound)?;
        Ok(Self { memory: Arc::clone(memory), reservations: RefCell::new(vec![reservation]), bytes: RefCell::new(bound), failure: RefCell::new(None) })
    }
    fn retain(&self, reservation: Arc<MemoryReservation>) -> Result<()> {
        let bytes = add(*self.bytes.borrow(), reservation.bytes())?;
        self.reservations.borrow_mut().push(reservation);
        *self.bytes.borrow_mut() = bytes;
        Ok(())
    }
    fn reserve(&self, bytes: usize) -> Result<()> { self.retain(self.memory.reserve(bytes)?) }
    fn charge<E: de::Error>(&self, bytes: Result<usize>) -> std::result::Result<(), E> {
        bytes.and_then(|bytes| self.reserve(bytes)).map_err(|error| {
            *self.failure.borrow_mut() = Some(error);
            E::custom("Configuration allocation budget exhausted")
        })
    }
    fn environment(&self, name: &str, environment: &impl ConfigurationEnvironment) -> Option<String> {
        if self.failure.borrow().is_some() { return None; }
        let result = environment.lookup(name, &self.memory).and_then(|value| value.map(|value| {
            self.retain(value.reservation)?;
            Ok(value.value.to_string())
        }).transpose());
        match result { Ok(value) => value, Err(error) => { *self.failure.borrow_mut() = Some(error); None } }
    }
    fn check(&self) -> Result<()> { match self.failure.borrow_mut().take() { Some(error) => Err(error), None => Ok(()) } }
}

#[derive(Clone, Copy)]
struct Seed<'a>(&'a Charges);
impl<'de> DeserializeSeed<'de> for Seed<'_> {
    type Value = Yaml;
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> std::result::Result<Yaml, D::Error> {
        self.0.charge(Ok(4096))?;
        deserializer.deserialize_any(self)
    }
}
impl<'de> Visitor<'de> for Seed<'_> {
    type Value = Yaml;
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.write_str("a YAML configuration value") }
    fn visit_bool<E: de::Error>(self, value: bool) -> std::result::Result<Yaml, E> { Ok(Yaml::Bool(value)) }
    fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<Yaml, E> { Ok(Yaml::Number(value.into())) }
    fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<Yaml, E> { Ok(Yaml::Number(value.into())) }
    fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<Yaml, E> { Ok(Yaml::Number(value.into())) }
    fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Yaml, E> { self.0.charge(bounded_step::text_bound(value.len()).ok_or_else(oversized))?; Ok(Yaml::String(value.into())) }
    fn visit_string<E: de::Error>(self, value: String) -> std::result::Result<Yaml, E> { self.0.charge(bounded_step::text_bound(value.capacity()).ok_or_else(oversized))?; Ok(Yaml::String(value)) }
    fn visit_unit<E: de::Error>(self) -> std::result::Result<Yaml, E> { Ok(Yaml::Null) }
    fn visit_none<E: de::Error>(self) -> std::result::Result<Yaml, E> { Ok(Yaml::Null) }
    fn visit_some<D: de::Deserializer<'de>>(self, deserializer: D) -> std::result::Result<Yaml, D::Error> { self.deserialize(deserializer) }
    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> std::result::Result<Yaml, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = sequence.next_element_seed(self)? { values.push(value); }
        Ok(Yaml::Sequence(values))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut mapping: A) -> std::result::Result<Yaml, A::Error> {
        let mut values = Mapping::new();
        while let Some(key) = mapping.next_key_seed(self)? {
            if values.contains_key(&key) { return Err(de::Error::custom("Duplicate YAML mapping key")); }
            values.insert(key, mapping.next_value_seed(self)?);
        }
        Ok(Yaml::Mapping(values))
    }
    fn visit_enum<A: EnumAccess<'de>>(self, tagged: A) -> std::result::Result<Yaml, A::Error> {
        let (tag, value) = tagged.variant_seed(TextSeed(self.0))?;
        Ok(Yaml::Tagged(Box::new(TaggedValue { tag: Tag::new(tag), value: value.newtype_variant_seed(self)? })))
    }
}
struct TextSeed<'a>(&'a Charges);
impl<'de> DeserializeSeed<'de> for TextSeed<'_> {
    type Value = String;
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> std::result::Result<String, D::Error> { deserializer.deserialize_string(self) }
}
impl<'de> Visitor<'de> for TextSeed<'_> {
    type Value = String;
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result { formatter.write_str("a YAML tag") }
    fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<String, E> { self.0.charge(bounded_step::tag_bound(value.len()).ok_or_else(oversized))?; Ok(value.into()) }
    fn visit_string<E: de::Error>(self, value: String) -> std::result::Result<String, E> { self.0.charge(bounded_step::tag_bound(value.capacity()).ok_or_else(oversized))?; Ok(value) }
}

fn add(left: usize, right: usize) -> Result<usize> { rtdb_value::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized) }
fn oversized() -> Anomaly { invalid("Configuration allocation size overflow") }
