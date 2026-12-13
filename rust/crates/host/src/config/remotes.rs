use std::collections::BTreeMap;
use rtdb_auth::Secret;
use super::yaml::{Yaml, YamlFields};
use rtdb_value::error::Result;
use super::invalid;

/// A named object-store remote and its storage credentials.
#[derive(Clone, Debug)]
pub enum RemoteConfig {
    S3 { access_key: Secret, secret_key: Secret },
    Azure { connection_string: Option<Secret>, storage_account_key: Option<Secret> },
}

pub(super) fn decode_map(remotes: Option<Yaml>) -> Result<BTreeMap<String, RemoteConfig>> {
    let Some(remotes) = remotes else { return Ok(BTreeMap::new()) };
    YamlFields::new(remotes, "remotes")?.into_entries().into_iter()
        .map(|(name, config)| Ok((name, decode(config)?)))
        .collect()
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
