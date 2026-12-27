use std::{collections::BTreeMap, path::{Component, Path}};
use rtdb_deploy_config::{Config, Fields, Local, Process, secret::{SecretRef, SecretVisitor, invalid, visit_engine_secrets}};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Only a local deployment can name media in the measured filesystem.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Media {
    Local(Local),
}

#[derive(Clone, Debug, PartialEq)]
struct Observation;

impl Fields for Observation {
    type Deployment = Media;
    type PoolClass = String;
    type AccountId = Value;
    type AssignmentRoot = Value;
    type GenesisDatabase = Value;
}

struct References(BTreeMap<String, String>);

impl SecretVisitor for References {
    fn visit(&self, reference: &SecretRef, _: &mut serde_yaml::Value) -> rtdb_value::error::Result<()> {
        if let SecretRef::Env(name) = reference && !self.0.contains_key(name) {
            return Err(invalid(format!("Secret environment variable '{name}' is not set")));
        }
        Ok(())
    }
}

fn clean_absolute(value: &Path) -> bool {
    let Some(text) = value.to_str() else { return false };
    text.starts_with('/') && !text.contains("//") && text.split('/').all(|part|part != "." && part != "..")
        && value.components().all(|part|matches!(part,Component::RootDir | Component::Normal(_)))
}

/// Resolves a node's local media through the production configuration decoder (`rtdb_deploy_config::Config`).
/// Check environment references against the retained container environment without opening secret files.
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
    let config = Config::<Observation>::parse(text)?;
    let Media::Local(local) = config.deployment;
    let Process::Node(mut node) = config.process else { return Err("filesystem performance measures a node process".into()) };
    local.validate_paths()?;
    let domain = Path::new(&local.domain);
    if !matches!(domain.components().next(), Some(Component::Normal(_))) || domain.file_name() != Some(local.domain.as_ref()) {
        return Err("the local domain must name one directory".into());
    }
    if node.advertise_host.is_some() || [Some(node.peer), node.probe].into_iter().flatten()
        .any(|address| !address.is_ipv6() || !address.ip().is_loopback()) {
        return Err("a local node listens and advertises on IPv6 loopback".into());
    }
    visit_engine_secrets(&mut node.engine, &References(environment))?;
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

    const LOCAL: &str = "
deployment:
  local:
    directory: /measured-objects/cell
    trust: /cert/ca.pem
    identity: {certificate: /cert/node.pem, privateKey: /cert/node.key}
    keepers: {zones: [euw1-az1], quietMs: 10000}
    domain: primary
    keys: {directory: /keys}
process:
  node:
    peer: '[::1]:7000'
    cache: /cache
    quotaBytes: 10000
    maxRecordBytes: 100
    engine:
      authn: !SingleRootUser
        password: !Env ROOT_PASSWORD
";

    #[test]
    fn only_a_local_node_with_resolved_references_and_separate_media_is_measured() {
        let check = |text: &str| validate_configuration(text, BTreeMap::from([("ROOT_PASSWORD".into(), "unreported".into())]), "primary");
        let proof = check(LOCAL).unwrap();
        assert_eq!(proof["databases"][0]["objects_path"], "/measured-objects/cell/objects/primary");
        assert!(!proof.to_string().contains("unreported"));
        assert!(validate_configuration(LOCAL, BTreeMap::new(), "primary").is_err());
        assert!(check(&LOCAL.replace("domain: primary", "domain: ../other")).is_err());
        assert!(check(&LOCAL.replace("/cache", "/measured-objects/cache")).is_err());
        assert!(check(&LOCAL.replace("quotaBytes:", "unknown:")).is_err());
    }

    #[test]
    fn a_cloud_deployment_or_a_missing_name_is_refused() {
        assert!(validate_configuration("", BTreeMap::new(), "primary").is_err());
        assert!(validate_configuration("deployment: {cloud: {}}\nprocess: {node: {}}\n", BTreeMap::new(), "primary").is_err());
    }
}
