#[cfg(any(feature = "multi", test))]
use super::yaml::Yaml;
use serde_json::Value;

#[cfg(any(feature = "multi", test))]
use super::invalid;
#[cfg(any(feature = "multi", test))]
use rtdb_value::error::Result;

/// The structural contract of a node's and a worker's engine settings, shared with the image release's label.
/// A cloud node gets its CloudWatch destination from the deployment document.
pub const HOSTED_CONFIGURATION_FIELDS: &str = include_str!("hosted-fields.json");

#[cfg(any(feature = "multi", test))]
pub(super) fn check(document: &Yaml) -> Result<()> {
    let fields = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON");
    check_value(document, &fields)
}

#[cfg(any(feature = "multi", test))]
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
        (Yaml::Sequence(values), Value::Array(item)) if item.len() == 1 => {
            values.iter().try_for_each(|value| check_value(value, &item[0]))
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
            "server: {ssl: {certificate: /tls/certificate.pem, privateKey: /tls/key.pem}}",
            "authn: !UserList {users: {principal: !BCrypt fixture}}",
            "remotes: {source: !S3 {accessKey: access, secretKey: secret}}",
            "domainStorage: {collectionInterval: PT10S, plaintextCache: {memoryBytes: 1024}}",
            "peerCache: {enabled: false, timeout: PT1S}",
            "modules: [!AzureMonitor {connectionString: fixture}]",
        ] {
            check(&parse_yaml(yaml).unwrap()).unwrap();
        }
        for yaml in [
            "query: {spillLimitByte: 123}",
            "compactor: {automatic: false}",
            "server: {ssl: {keyStore: /tls/server.jks, keyStorePassword: fixture}}",
            "authn: !UserList {user: {principal: !BCrypt fixture}}",
            "remotes: {source: !S3 {accessKey: access, secretTypo: secret}}",
            "remotes: {source: !Kafka {bootstrapServers: broker}}",
            "remotes: {source: !Postgres {hostname: source, database: source, username: user, password: fixture}}",
            "logClusters: {source: !Kafka {propertiesMap: {security.protocol: SSL}}}",
            "log: !Local {path: /log}",
            "storage: !Local {path: /objects}",
            "log: !Env LOG",
            "domainStorage: {collectionInterval: !Env INTERVAL}",
            "server: {ssl: {certificate: /tls/certificate.pem, privateKey: !Env RTDB_TLS_KEY}}",
            "domainStorage: {keyService: {kmsKeyId: arn}}",
            "domainStorage: {domain: pool, keyService: {files: /keys}}",
            "domainStorage: {bucket: data}",
            "defaultV1Serving: true",
            "defaultLocalErasure: true",
            "defaultKafkaErasure: true",
            "skipDbs: [fixture]",
            "modules: [!Other {}]",
            "modules: [!CloudWatch {namespace: rtdb.metrics}]",
        ] {
            assert!(check(&parse_yaml(yaml).unwrap()).is_err());
        }
    }
}
