use std::{collections::BTreeMap, path::{Component, Path}};
use rtdb_deploy::{config::{Config, Process}, deployment::Deployment, secret::Environment};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn clean_absolute(value: &Path) -> bool {
    let Some(text) = value.to_str() else { return false };
    text.starts_with('/') && !text.contains("//") && text.split('/').all(|part|part != "." && part != "..")
        && value.components().all(|part|matches!(part,Component::RootDir | Component::Normal(_)))
}

/// Resolves a node's local media through the production configuration decoder (`rtdb_deploy::config::Config`).
/// Inputs are retained configuration bytes and the exact explicit container environment, which resolves only secret
/// references.
/// A local cell keeps its registers under `<directory>/registers/` and its storage domain's objects under
/// `<directory>/objects/<domain>/`, so the cell directory is what is measured: it must lie beneath `/measured-objects`,
/// and the node's disk cache outside it. The node's log is its keepers', in their own processes.
/// The caller must keep runtime mounts outside `/measured-objects` and reject overlapping binds.
/// Returns digest-bound lexical paths; mount routing is verified separately in the running container.
/// Returns an error for a cloud deployment, a process other than a node, or a cell directory or cache that escapes
/// the measured boundary. No provider, credential source or task is opened.
pub fn validate_configuration(
    text: &str,
    environment: BTreeMap<String, String>,
    database_name: &str,
) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
    if database_name.is_empty() || database_name.len() > 128 || !database_name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')) {
        return Err("invalid configured database name".into());
    }
    if text.len()>1024*1024 || environment.len()>1024 || environment.iter().any(|(k,v)|k.len()>4096 || v.len()>65536) { return Err("configuration validation input limit exceeded".into()); }
    let environment_bytes=serde_json::to_vec(&environment)?;
    let config=Config::decode_with_environment(text,&Environment::from_map(environment))?;
    let Deployment::Local(local)=&config.deployment else { return Err("filesystem performance requires a local deployment".into()); };
    let Process::Node(node)=&config.process else { return Err("filesystem performance measures a node process".into()); };
    let root=Path::new("/measured-objects");
    if !clean_absolute(&local.directory) || !local.directory.starts_with(root)
        || !clean_absolute(&node.cache) || node.cache.starts_with(root) || root.starts_with(&node.cache) {
        return Err("the local cell directory or the node cache escapes the measured local boundary".into());
    }
    let objects=local.directory.join("objects").join(&local.domain);
    Ok(json!({"schema_version":2,"configuration_sha256":format!("{:x}",Sha256::digest(text.as_bytes())),
        "environment_sha256":format!("{:x}",Sha256::digest(environment_bytes)),"mount_target":"/measured-objects",
        "databases":[{"name":database_name,"cell_directory":local.directory.display().to_string(),"domain":local.domain,
            "objects_path":objects.display().to_string(),"cache_path":node.cache.display().to_string()}],
        "attached_databases_allowed":false,"runtime_configuration_changes_allowed":false}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cloud_deployment_or_a_missing_name_is_refused() {
        assert!(validate_configuration("", BTreeMap::new(), "primary").is_err());
        assert!(validate_configuration("deployment: {cloud: {}}\nprocess: {node: {}}\n", BTreeMap::new(), "primary").is_err());
    }
}
