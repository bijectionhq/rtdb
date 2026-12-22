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
        keepers: Keepers { zones: vec!["euw1-az1".into()], quiet_ms: 1000, clock_bounds: None },
        domain: "local".into(),
        keys: FileKeyHome { directory: directory.join("keys") },
    })
}

#[tokio::test]
async fn a_local_deployment_keeps_its_registers_objects_and_keys_under_its_directories() {
    let directory = tempfile::tempdir().unwrap();
    let deployment = local(directory.path());
    let bound = Bound::open(&deployment, rtdb_effects::system::effects()).await.unwrap();

    let registers = register_store(&bound).await.unwrap();
    let registers = rtdb_store::register::RegisterStore::new(registers);
    registers.create("probe", bytes::Bytes::from_static(b"x")).await.unwrap();
    assert!(registers.get_tagged("probe").await.unwrap().is_some());
    assert!(directory.path().join("registers").exists());

    let home = key_home(&bound).await.unwrap();
    assert_eq!(home.domain().as_str(), "local");
    let scope = PoolAddress::new("cell", "pool").unwrap();
    let media = domain_media(&bound, &home, &scope).await.unwrap();
    assert!(matches!(media.storage.keys, Keys::Retiring(_)), "a node over a storage domain holds the retirement");
    assert!(media.storage.objects.retirement.is_some(), "a node over a storage domain holds the provider retirement");
    assert!(directory.path().join("objects").exists());
    let generation = KeyName { space: SpaceId([3; 32]), generation: 1 };
    media.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(media.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);

    let worker = worker_storage_media(&bound, &home, &scope).await.unwrap();
    assert!(matches!(worker.keys, Keys::Shared(_)), "a worker holds only a shared key service");
    assert!(worker.objects.retirement.is_none(), "a worker holds no provider retirement");
    assert_eq!(worker.keys.service().state(generation).await.unwrap(), GenerationState::Live);
    assert!(directory.path().join("keys").exists());
}

#[tokio::test]
async fn a_document_that_names_other_media_opens_none_of_them() {
    let directory = tempfile::tempdir().unwrap();
    let right = local(directory.path());
    let mut wrong = right.clone();
    let Deployment::Local(named) = &mut wrong else { unreachable!() };
    named.keys.directory = directory.path().join("empty-keys");
    let scope = PoolAddress::new("cell", "pool").unwrap();
    let bound = Bound::open(&right, rtdb_effects::system::effects()).await.unwrap();
    let records = rtdb_cell_records::records::ControlRecords::new(register_store(&bound).await.unwrap());
    records.bind_pool_domain(&rtdb_store::register::Pool::new("pool"), &right.binding()).await.unwrap();
    bound_key_home(&bound, &records, &scope).await.unwrap();
    let misled = Bound::open(&wrong, rtdb_effects::system::effects()).await.unwrap();
    let refused = bound_key_home(&misled, &records, &scope).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_records::errors::POOL_DOMAIN);
    assert!(!directory.path().join("empty-keys").exists(), "nothing is opened under the wrong name");
}

#[test]
fn a_binding_names_each_medium_that_can_be_empty() {
    let config = crate::config::Config::decode(crate::config::tests::CLOUD).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud document") };
    let bound = config.deployment.binding();
    let changed = |change: fn(&mut crate::deployment::Cloud)| {
        let mut cloud = cloud.clone();
        change(&mut cloud);
        Deployment::Cloud(cloud).binding()
    };
    let elsewhere = || crate::deployment::CloudObjects::S3(crate::deployment::S3Location { bucket: "elsewhere".into(), prefix: None });
    assert_ne!(changed(|cloud| cloud.domain = "other".into()), bound);
    assert_ne!(changed(|cloud| cloud.keys.primary_bucket = "elsewhere".into()), bound);
    assert_ne!(changed(|cloud| cloud.keys.replica_bucket = "elsewhere".into()), bound);
    let mut moved = cloud.clone();
    moved.objects = elsewhere();
    assert_ne!(Deployment::Cloud(moved).binding(), bound);
}

#[tokio::test]
async fn a_cloud_deployment_without_an_aws_credential_selection_refuses_to_bind() {
    let config = crate::config::Config::decode(crate::config::tests::CLOUD).unwrap();
    let error = Bound::open(&config.deployment, rtdb_effects::system::effects()).await.err().unwrap();
    assert_eq!(error.code, rtdb_identity_aws::errors::AWS_CREDENTIALS);
}

#[test]
fn a_cloud_document_decodes_its_aws_settings_from_the_root_environment_only() {
    let environment = crate::secret::Environment::from_map([
        ("RTDB_AWS_CREDENTIALS".to_owned(), "process".to_owned()),
    ].into());
    let error = crate::config::Config::decode_with_environment(crate::config::tests::CLOUD, &environment).unwrap_err();
    assert_eq!(error.code, rtdb_identity_aws::errors::AWS_CREDENTIALS);
}
