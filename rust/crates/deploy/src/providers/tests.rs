use {rtdb_value::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_keys::GenerationState;

use super::*;
use crate::deployment::{FileKeyHome, Keepers, Local};

fn local(directory: &Path) -> Deployment {
    let file = |name: &str| directory.join(name);
    Deployment::Local(Local {
        directory: directory.to_owned(),
        trust: file("trust.pem"),
        identity: CertificateFiles { certificate: file("node.pem"), private_key: file("node.key") },
        keepers: Keepers { zones: vec!["euw1-az1".into()], quiet_ms: 1000 },
        domain: "local".into(),
        keys: FileKeyHome { directory: directory.join("keys") },
    })
}

#[tokio::test]
async fn gcs_credential_sources_are_explicit_before_transport_binding() {
    let managed: crate::deployment::GcsObjects = serde_yaml::from_str(
        "projectId: project\nbucket: objects\ncredentials: {source: managedMetadata}\n",
    ).unwrap();
    assert_eq!(managed.credentials, Some(GcsCredentials::ManagedMetadata));
    let file: crate::deployment::GcsObjects = serde_yaml::from_str(
        "projectId: project\nbucket: objects\ncredentials: {source: tokenFile, path: /run/token, userProject: payer}\n",
    ).unwrap();
    assert!(matches!(file.credentials, Some(GcsCredentials::TokenFile { path, user_project })
        if path == Path::new("/run/token") && user_project.as_deref() == Some("payer")));
    assert!(serde_yaml::from_str::<crate::deployment::GcsObjects>(
        "projectId: project\nbucket: objects\ncredentials: {source: adc}\n",
    ).is_err());
    let unconfigured: crate::deployment::GcsObjects = serde_yaml::from_str(
        "projectId: project\nbucket: objects\nendpoint: invalid-url\n",
    ).unwrap();
    let root = rtdb_blob::StorageRoot::root();
    let effects = rtdb_effects::system::effects();
    let result = cloud_objects(&CloudObjects::Gcs(unconfigured), &root, &effects, false).await;
    assert!(matches!(result, Err(error) if error.code == rtdb_cloud_identity::errors::GCP_CREDENTIALS));
}

#[tokio::test]
async fn a_local_deployment_keeps_its_registers_objects_and_keys_under_its_directories() {
    let directory = tempfile::tempdir().unwrap();
    let deployment = local(directory.path());
    let effects = rtdb_effects::system::effects();

    let registers = register_store(&deployment, &effects).await.unwrap();
    let registers = rtdb_store::register::RegisterStore::new(registers);
    registers.create("probe", bytes::Bytes::from_static(b"x")).await.unwrap();
    assert!(registers.get_tagged("probe").await.unwrap().is_some());
    assert!(directory.path().join("registers").exists());

    let home = key_home(&deployment, &effects).await.unwrap();
    assert_eq!(home.domain().as_str(), "local");
    let scope = PoolAddress::new("cell", "pool").unwrap();
    let media = domain_media(&deployment, &home, &scope, &effects).await.unwrap();
    assert!(matches!(media.storage.keys, Keys::Retiring(_)), "a node over a storage domain holds the retirement");
    assert!(media.storage.objects.retirement.is_some(), "a node over a storage domain holds the provider retirement");
    assert!(directory.path().join("objects").exists());
    let generation = KeyName { space: SpaceId([3; 32]), generation: 1 };
    media.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(media.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);

    let worker = worker_storage_media(&deployment, &home, &scope, &effects).await.unwrap();
    assert!(matches!(worker.keys, Keys::Shared(_)), "a worker holds only a shared key service");
    assert!(worker.objects.retirement.is_none(), "a worker holds no provider retirement");
    assert_eq!(worker.keys.service().state(generation).await.unwrap(), GenerationState::Live);
    assert!(directory.path().join("keys").exists());
}
