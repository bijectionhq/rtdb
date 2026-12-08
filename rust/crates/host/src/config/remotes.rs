use std::collections::BTreeMap;
use rtdb_auth::Secret;
use rtdb_format::config::{Yaml, YamlFields};
use rtdb_value::error::Result;
use super::invalid;

/// A named object-store remote. Sources take their connections only from typed key-home credentials (pass F §3.2,
/// I10-03), so there is no Kafka remote and no property bag.
#[derive(Clone, Debug)]
pub enum RemoteConfig {
    S3 { access_key: Secret, secret_key: Secret },
    Azure { connection_string: Option<Secret>, storage_account_key: Option<Secret> },
}

pub(super) fn decode_maps(clusters: Option<Yaml>, remotes: Option<Yaml>) -> Result<BTreeMap<String, RemoteConfig>> {
    let mut output = BTreeMap::new();
    for (field, value) in [("logClusters", clusters), ("remotes", remotes)] {
        if let Some(value) = value {
            for (name, config) in YamlFields::new(value, field)?.into_entries() {
                if output.contains_key(&name) { return Err(rtdb_value::error::Anomaly::incorrect("rtdb.host/duplicate-remote-alias", format!("alias appears under both 'logClusters:' and 'remotes:': {name}"))); }
                output.insert(name, decode(config)?);
            }
        }
    }
    Ok(output)
}
fn decode(value: Yaml) -> Result<RemoteConfig> {
    let (tag, mut fields) = YamlFields::tagged(value, "remote")?;
    let remote = match tag.as_str() {
        "!S3" => RemoteConfig::S3 { access_key: Secret::new(fields.required_string("accessKey")?), secret_key: Secret::new(fields.required_string("secretKey")?) },
        "!AzureBlob" => RemoteConfig::Azure { connection_string: fields.nullable_string("connectionString")?.map(Secret::new), storage_account_key: fields.nullable_string("storageAccountKey")?.map(Secret::new) },
        _ => return Err(invalid(format!("Unknown remote configuration tag '{tag}'"))),
    };
    fields.finish()?;
    Ok(remote)
}
