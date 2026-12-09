use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_host::config::{ConfigurationEnvironment, EnvironmentValue, NodeConfiguration, ParsedConfiguration};
use rtdb_value::error::Result;

struct Environment(BTreeMap<String, String>);
impl ConfigurationEnvironment for Environment {
    fn lookup(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<Option<EnvironmentValue>> {
        self.0.get(name).map(|value| EnvironmentValue::copy(value, memory)).transpose()
    }
}
fn empty() -> Environment { Environment(BTreeMap::new()) }

#[test]
fn bounded_yaml_preserves_provider_tags_aliases_and_environment_defaults() {
    let memory = MemoryBudget::new(8 * 1024 * 1024);
    let yaml = "nodeId: &name shared-host\nserver: {host: *name, port: 0}\nflightSql: null\ndiskCache: {path: !Env RTDB_CACHE_PATH}\n";
    let environment = Environment(BTreeMap::from([("RTDB_CACHE_PATH".into(), "/tmp/native-cache".into()), ("RTDB_PASSWORD".into(), "password".into())]));
    let parsed = ParsedConfiguration::from_yaml(yaml, &environment, &memory, false, std::time::UNIX_EPOCH).unwrap();
    let expected = NodeConfiguration::from_yaml_with_environment(yaml, &|name| environment.0.get(name).cloned(), false, std::time::UNIX_EPOCH).unwrap();
    assert_eq!(parsed.configuration().disk_cache.as_ref().unwrap().path, expected.disk_cache.unwrap().path);
    assert_eq!(parsed.configuration().disk_cache.as_ref().unwrap().path, std::path::Path::new("/tmp/native-cache"));
    assert_eq!(parsed.configuration().node_id, "shared-host");
    assert_eq!(parsed.configuration().server.as_ref().unwrap().host, "shared-host");
    assert!(memory.used_bytes() > yaml.len());
    drop(parsed); assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn bounded_yaml_refuses_the_retired_compactor_option() {
    let memory = MemoryBudget::new(1_000_000);
    let yaml = "compactor: {automatic: !Env RTDB_RETIRED_COMPACTOR_AUTOMATIC}";
    let Err(error) = ParsedConfiguration::from_yaml(yaml, &empty(), &memory, false, std::time::UNIX_EPOCH) else {
        panic!("the retired compactor option was accepted");
    };
    assert_eq!(error.code.name, "rtdb.host/invalid-node-config");
    assert!(error.to_string().contains("compactor.automatic"), "{error}");
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn yaml_alias_expansion_reserves_each_copied_node_before_construction() {
    let memory = MemoryBudget::new(400_000);
    let yaml = "a: &a [0, 0, 0, 0, 0, 0, 0, 0]\nb: &b [*a, *a, *a, *a, *a, *a, *a, *a]\nc: [*b, *b, *b, *b, *b, *b, *b, *b]\n";
    assert!(matches!(ParsedConfiguration::from_yaml(yaml, &empty(), &memory, false, std::time::UNIX_EPOCH), Err(error) if error.code.name == "rtdb/memory-budget-exceeded"));
    assert!(memory.peak_bytes() <= memory.limit_bytes());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn environment_expansion_fails_before_copying_an_oversized_explicit_or_default_value() {
    for yaml in ["nodeId: !Env BIG", ""] {
        let memory = MemoryBudget::new(200_000);
        let environment = Environment(BTreeMap::from([("BIG".into(), "x".repeat(4096)), ("RTDB_NODE_ID".into(), "x".repeat(4096))]));
        assert!(matches!(ParsedConfiguration::from_yaml(yaml, &environment, &memory, false, std::time::UNIX_EPOCH), Err(error) if error.code.name == "rtdb/memory-budget-exceeded"));
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn configuration_charge_transfers_before_execution_region_initialization() {
    let bootstrap = MemoryBudget::new(8 * 1024 * 1024);
    let parsed = ParsedConfiguration::from_yaml("server: null\nflightSql: null\n", &empty(), &bootstrap, false, std::time::UNIX_EPOCH).unwrap();
    let bound = bootstrap.used_bytes();
    let (configuration, execution, lease) = parsed.into_execution(8 * 1024 * 1024).unwrap();
    assert_eq!(bootstrap.used_bytes(), 0);
    assert_eq!(execution.limit_bytes(), 4 * 1024 * 1024);
    assert_eq!(execution.used_bytes(), bound);
    drop(configuration); drop(lease);
    assert_eq!(execution.used_bytes(), 0);
}

#[test]
fn duplicate_keys_and_recursive_aliases_do_not_escape_the_parser_region() {
    for yaml in ["nodeId: first\nnodeId: second", "nodeId: &a [*a]"] {
        let memory = MemoryBudget::new(2 * 1024 * 1024);
        assert!(ParsedConfiguration::from_yaml(yaml, &empty(), &memory, false, std::time::UNIX_EPOCH).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn bounded_document_exposes_unknown_options_before_semantic_decode_and_retains_its_charge() {
    let memory = MemoryBudget::new(2 * 1024 * 1024);
    let document = rtdb_host::config::ParsedYamlDocument::from_yaml("customHook: !Jvm {factory: example.Factory}\n", &empty(), &memory).unwrap();
    assert!(document.value().as_mapping().unwrap().contains_key(rtdb_host::config::yaml::Yaml::String("customHook".into())));
    assert_eq!(document.allocation_bound(), memory.used_bytes());
    assert!(document.into_node_configuration(&empty(), false, std::time::UNIX_EPOCH).is_err());
    assert_eq!(memory.used_bytes(), 0);
}
