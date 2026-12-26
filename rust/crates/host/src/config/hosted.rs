#[path = "hosted_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hosted_step;

use serde_json::{Map, Value};
use serde_yaml::{Mapping, value::TaggedValue};

use super::invalid;
use super::yaml::Yaml;
use hosted_step::{Check, Rule, Shape};
use rtdb_value::error::{Anomaly, Result};

/// The structural contract of a node's and a worker's engine settings, shared with the image release's label.
/// A cloud node gets its CloudWatch destination from the deployment document.
pub const HOSTED_CONFIGURATION_FIELDS: &str = include_str!("hosted-fields.json");

pub(super) fn check(document: &Yaml) -> Result<()> {
    #[allow(clippy::expect_used, reason = "The text is a constant of this program.")]
    let fields = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON");
    check_value(document, &fields, "")
}

/// Refuses a setting that is not in the table. The refusal names the setting by its path and never repeats a value, because
/// a value may be a secret.
fn check_value(value: &Yaml, fields: &Value, path: &str) -> Result<()> {
    match hosted_step::check(shape(value), rule(fields)) {
        Check::Accept => Ok(()),
        Check::Refuse => Err(malformed(path)),
        Check::Tag(value, tags) => check_tagged(value, tags, path),
        Check::Fields(values, keys) => values.iter().try_for_each(|(name, value)| check_field(name, value, keys, path)),
        Check::Items(values, item) => values.iter().try_for_each(|value| check_value(value, item, path)),
    }
}

fn check_tagged(value: &TaggedValue, tags: &Value, path: &str) -> Result<()> {
    let tag = value.tag.to_string();
    let selected = tags.get(tag.as_str()).ok_or_else(|| malformed(path))?;
    check_value(&value.value, selected, path)
}

fn check_field(name: &Yaml, value: &Yaml, keys: &Map<String, Value>, path: &str) -> Result<()> {
    let name = name.as_str().ok_or_else(|| malformed(path))?;
    let path = if path.is_empty() { name.to_owned() } else { format!("{path}.{name}") };
    let field = hosted_step::entry(keys.get(name), keys.get("*"))
        .ok_or_else(|| invalid(format!("Unknown engine setting '{path}'")))?;
    check_value(value, field, &path)
}

fn malformed(path: &str) -> Anomaly {
    invalid(match path {
        "" => "The engine settings must be a mapping of named fields".to_owned(),
        _ => format!("The engine setting '{path}' has an unexpected tag or shape"),
    })
}

fn shape(value: &Yaml) -> Shape<&Mapping, &[Yaml], &TaggedValue> {
    match value {
        Yaml::Null => Shape::Null,
        Yaml::Bool(_) | Yaml::Number(_) | Yaml::String(_) => Shape::Scalar,
        Yaml::Mapping(values) => Shape::Mapping(values),
        Yaml::Sequence(values) => Shape::Sequence(values),
        Yaml::Tagged(value) => Shape::Tagged(value),
    }
}

/// An entry of the table that is no rule takes nothing: a list must hold exactly one entry.
fn rule(fields: &Value) -> Rule<&Map<String, Value>, &Value, &Value> {
    if let Some(tags) = fields.get("$tags") { return Rule::Tags(tags); }
    match fields {
        Value::Bool(true) => Rule::Scalar,
        Value::Object(keys) => Rule::Fields(keys),
        Value::Array(items) => match items.as_slice() {
            [item] => Rule::Items(item),
            _ => Rule::Nothing,
        },
        Value::Null | Value::Bool(false) | Value::Number(_) | Value::String(_) => Rule::Nothing,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::yaml::parse_yaml;

    #[test]
    fn hosted_fields_check_nested_settings_and_provider_tags() {
        for yaml in [
            "query: {spillLimitBytes: 123}",
            "compactor: {threads: 2}",
            "pgwire: {maxConnections: 8}",
            "paging: {pageTokenTtl: PT5M}",
            "typedReadTimeout: PT1M",
            "authn: !UserList {users: {principal: {incarnation: 00000000-0000-0000-0000-000000000001, password: !BCrypt fixture}}}",
            "modules: []",
            "{defaultTz: ~, compactor: ~, modules: ~}",
            "censusClientRoots: [metering]",
            "domainStorage: {collectionInterval: PT10S, plaintextCache: {memoryBytes: 1024}}",
            "domainStorage: {coldTier: {enabled: true, warmWindowDays: 7, indexedRowGroupRows: 8192, archiveRowGroupRows: 32768, maxPatchRatioBps: 2000}}",
            "analytical: {mode: stateless_reader, analyticalMemoryBytes: 67108864, parallelSlices: 4, analyticalEndpoints: ['grpc+tls://r1:50051']}",
            "peerCache: {enabled: false, timeout: PT1S}",
        ] {
            check(&parse_yaml(yaml).unwrap()).unwrap();
        }
        for yaml in [
            "query: {spillLimitByte: 123}",
            "compactor: {automatic: false}",
            "server: {host: 0.0.0.0, port: 5432}",
            "grpc: {port: 3000}",
            "pgwire: {port: 5432}",
            "authn: !UserList {user: {principal: !BCrypt fixture}}",
            "log: !Local {path: /log}",
            "storage: !Local {path: /objects}",
            "log: !Env LOG",
            "authn: ~",
            "modules: {}",
            "domainStorage: {collectionInterval: !Env INTERVAL}",
            "pgwire: {maxConnections: !Env RTDB_CONNECTIONS}",
            "domainStorage: {keyService: {kmsKeyId: arn}}",
            "domainStorage: {domain: pool, keyService: {files: /keys}}",
            "domainStorage: {bucket: data}",
            "defaultV1Serving: true",
            "defaultLocalErasure: true",
            "defaultKafkaErasure: true",
            "skipDbs: [fixture]",
            "modules: [!Other {}]",
            "modules: [!CloudWatch {namespace: rtdb.metrics}]",
            "domainStorage: {coldTier: {unknownField: 1}}",
            "analytical: {unknownField: 1}",
        ] {
            assert!(check(&parse_yaml(yaml).unwrap()).is_err());
        }
    }
    #[test]
    fn a_refusal_names_the_setting_and_never_a_value() {
        for (yaml, named) in [
            ("remotes: {source: !S3 {accessKey: hunter2, secretKey: hunter2}}", "'remotes'"),
            ("indexer: {logLimit: 1}", "'indexer'"),
            ("search: {threads: 1}", "'search.threads'"),
            ("search: {writeFormat: 1}", "'search.writeFormat'"),
            ("defaultCheckpointRestoreDirectory: /restore", "'defaultCheckpointRestoreDirectory'"),
            ("compactor: {thread: 1}", "'compactor.thread'"),
            ("authn: !SingleRootUser {passwort: hunter2}", "'authn.passwort'"),
            ("authn: !SingleRootUser {password: [hunter2]}", "'authn.password'"),
            ("authn: hunter2", "'authn'"),
        ] {
            let error = check(&parse_yaml(yaml).unwrap()).unwrap_err().to_string();
            assert!(error.contains(named) && !error.contains("hunter2"), "{yaml}: {error}");
        }
    }
}
