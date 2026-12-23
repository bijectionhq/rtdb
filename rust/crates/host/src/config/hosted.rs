use super::yaml::Yaml;
use serde_json::Value;

use super::invalid;
use rtdb_value::error::Result;

/// The structural contract of a node's and a worker's engine settings, shared with the image release's label.
/// A cloud node gets its CloudWatch destination from the deployment document.
pub const HOSTED_CONFIGURATION_FIELDS: &str = include_str!("hosted-fields.json");

pub(super) fn check(document: &Yaml) -> Result<()> {
    #[allow(clippy::expect_used, reason = "The text is a constant of this program.")]
    let fields = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON");
    check_value(document, &fields)
}

fn check_value(value: &Yaml, fields: &Value) -> Result<()> {
    let rejected = || invalid("Unexpected field, tag, or value shape in Multi RTDB configuration");
    if let Some(tags) = fields.get("$tags") {
        let Yaml::Tagged(value) = value else { return Err(rejected()); };
        let tag = value.tag.to_string();
        let selected = tags.get(tag.as_str()).ok_or_else(rejected)?;
        return check_value(&value.value, selected);
    }

    match (value, fields) {
        (Yaml::Null, _) => Ok(()),
        (Yaml::Bool(_) | Yaml::Number(_) | Yaml::String(_), Value::Bool(true)) => Ok(()),
        (Yaml::Mapping(values), Value::Object(keys)) => {
            for (name, value) in values {
                let name = name.as_str().ok_or_else(rejected)?;
                let field = keys.get(name).or_else(|| keys.get("*")).ok_or_else(rejected)?;
                check_value(value, field)?;
            }
            Ok(())
        }
        (Yaml::Sequence(values), Value::Array(items)) => {
            let [item] = items.as_slice() else { return Err(rejected()); };
            values.iter().try_for_each(|value| check_value(value, item))
        }
        _ => Err(rejected()),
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
            "remotes: {source: !S3 {accessKey: access, secretKey: secret}}",
            "modules: []",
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
            "remotes: {source: !S3 {accessKey: access, secretTypo: secret}}",
            "remotes: {source: !Kafka {bootstrapServers: broker}}",
            "remotes: {source: !Postgres {hostname: source, database: source, username: user, password: fixture}}",
            "log: !Local {path: /log}",
            "storage: !Local {path: /objects}",
            "log: !Env LOG",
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
}
