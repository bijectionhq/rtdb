#[cfg(any(feature = "multi", test))]
use rtdb_format::config::Yaml;
use serde_json::Value;

#[cfg(any(feature = "multi", test))]
use super::invalid;
#[cfg(any(feature = "multi", test))]
use rtdb_types::Result;

/// Structural contract shared by the Multi launcher and image release consumers.
pub const HOSTED_CONFIGURATION_FIELDS: &str = include_str!("hosted-fields.json");

#[cfg(any(feature = "multi", test))]
pub(super) fn check(document: &Yaml) -> Result<()> {
    let fields = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON");
    check_value(document, &fields)
}

#[cfg(feature = "multi")]
pub(super) fn check_local(document: &Yaml) -> Result<()> {
    let mut fields: Value = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON");
    fields["domainStorage"]["keyService"] = serde_json::json!({ "files": true });
    fields["peerCache"] = serde_json::json!({ "enabled": true, "timeout": true });
    check_value(document, &fields)
}

pub fn native_multi_configuration_fields() -> Value {
    let Value::Object(mut fields) = serde_json::from_str(HOSTED_CONFIGURATION_FIELDS)
        .expect("the embedded hosted configuration contract is valid JSON")
    else { unreachable!("the hosted configuration contract is a mapping") };
    let extensions: serde_json::Map<String, Value> = serde_json::from_str(include_str!("native-multi-fields.json"))
        .expect("the embedded native Multi configuration extension is a valid mapping");
    fields.extend(extensions);
    Value::Object(fields)
}

/// A hosted node's key home is the domain's key buckets under its AWS KMS key: `domainStorage.keyService` with
/// `kmsKeyArn`. A local `files` medium, or no domain storage, which leaves a node on a file or in-memory KMS, is refused
/// `rtdb.server/hosted-key-home`, whatever the structural contract admits.
#[cfg(feature = "multi")]
pub(super) fn require_kms_key_home(storage: Option<&super::DomainStorageSettings>) -> Result<()> {
    match storage.map(|storage| &storage.key_service) {
        Some(super::KeyServiceSettings::Buckets { .. }) => Ok(()),
        Some(super::KeyServiceSettings::Files(_)) | None => Err(rtdb_types::Anomaly::incorrect("rtdb.server/hosted-key-home",
            "A hosted node keeps its keys under AWS KMS: domainStorage.keyService needs kmsKeyArn and the key buckets")),
    }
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
        (Yaml::Tagged(value), Value::Bool(true)) if value.tag == "Env" => {
            rtdb_format::config::scalar_string(&value.value, "!Env").map(|_| ())
        }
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
    use rtdb_format::config::parse_yaml;

    #[test]
    fn hosted_fields_check_nested_settings_and_provider_tags() {
        for yaml in [
            "query: {spillLimitBytes: 123}",
            "compactor: {threads: 2}",
            "authn: !UserList {users: {principal: !BCrypt fixture}}",
            "remotes: {source: !Kafka {propertiesMap: {security.protocol: SSL}}}",
            "domainStorage: {bucket: !Env BUCKET, domain: pool, keyService: {primaryBucket: keys, replicaBucket: replica, kmsKeyArn: arn, replicaKmsKeyArn: arn}}",
        ] {
            check(&parse_yaml(yaml).unwrap()).unwrap();
        }
        for yaml in [
            "query: {spillLimitByte: 123}",
            "compactor: {automatic: false}",
            "authn: !UserList {user: {principal: !BCrypt fixture}}",
            "remotes: {source: !Kafka {propertiesTypo: {security.protocol: SSL}}}",
            "remotes: {source: !Postgres {hostname: source, database: source, username: user, password: fixture}}",
            "logClusters: {source: !Kafka {propertiesMap: {security.protocol: SSL}}}",
            "log: !Local {path: /log}",
            "storage: !Local {path: /objects}",
            "log: !Env LOG",
            "domainStorage: {keyService: {kmsKeyId: arn}}",
            "domainStorage: {domain: pool, keyService: {files: /keys}}",
            "defaultV1Serving: true",
            "defaultLocalErasure: true",
            "defaultKafkaErasure: true",
            "skipDbs: [fixture]",
            "modules: [!Other {}]",
        ] {
            assert!(check(&parse_yaml(yaml).unwrap()).is_err());
        }
    }

    #[cfg(feature = "multi")]
    #[test]
    fn a_hosted_node_keeps_its_keys_under_aws_kms_and_never_on_a_file_or_in_memory() {
        let decode = |yaml: &str| crate::config::DomainStorageSettings::decode(parse_yaml(yaml).unwrap()).unwrap();
        let kms = decode("{bucket: data, domain: pool, keyService: {primaryBucket: keys, replicaBucket: replica, \
            kmsKeyArn: 'arn:aws:kms:eu-north-1:111122223333:key/mrk-1', replicaKmsKeyArn: 'arn:aws:kms:eu-west-1:111122223333:key/mrk-1'}}");
        require_kms_key_home(Some(&kms)).unwrap();
        let files = decode("{domain: pool, keyService: {files: /keys}}");
        assert_eq!(require_kms_key_home(Some(&files)).unwrap_err().code, "rtdb.server/hosted-key-home");
        assert_eq!(require_kms_key_home(None).unwrap_err().code, "rtdb.server/hosted-key-home",
            "with no domain storage a node would fall back to a file or in-memory key home");
    }
}
