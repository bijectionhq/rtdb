use {rtdb_storage_encoding::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_keys::GenerationState;

use super::*;
use rtdb_deploy_config::{FileKeyHome, Keepers, Local};

fn local(directory: &Path) -> Deployment {
    let file = |name: &str| directory.join(name);
    Deployment::Local(Local {
        directory: directory.to_owned(),
        trust: file("trust.pem"),
        identity: CertificateFiles { certificate: file("node.pem"), private_key: file("node.key") },
        keepers: Keepers { zones: vec!["euw1-az1".into()], quiet_ms: 1000, clock_bounds: None, operator_key: None },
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
    let generation = KeyName::token(SpaceId([3; 32]), 1);
    media.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(media.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);

    let worker = worker_storage_media(&bound, &home, &scope).await.unwrap();
    assert!(matches!(worker.keys, Keys::Shared(_)), "a worker holds only a shared key service");
    assert!(worker.objects.retirement.is_none(), "a worker holds no provider retirement");
    assert_eq!(worker.keys.service().state(generation).await.unwrap(), GenerationState::Live);
    assert!(directory.path().join("keys").exists());
}

#[tokio::test]
async fn a_segment_key_lies_in_the_logs_own_key_home() {
    use logkeeper_proto::SegmentKeys as _;
    let directory = tempfile::tempdir().unwrap();
    let deployment = local(directory.path());
    let bound = Bound::open(&deployment, rtdb_effects::system::effects()).await.unwrap();
    let keys = log_key_home(&bound).await.unwrap().segment_keys().await.unwrap();
    let log = logkeeper_contract::LogRef {
        cluster: logkeeper_contract::ClusterId::new("cell").unwrap(),
        owner: logkeeper_contract::GroupId::new(
            logkeeper_contract::ScopeId::new("local").unwrap(), logkeeper_contract::OwnerGroup::new("pool").unwrap(),
        ),
        log: logkeeper_contract::LogId(1),
    };
    let version = logkeeper_contract::HeadVersion(1);
    use rtdb_effects::deterministic::{Seed, SeededEntropy};
    let key = bijection_effects::Entropy::draw_key(&SeededEntropy::new(Seed(7))).unwrap();
    keys.create(&log, logkeeper_contract::SegmentId(1), version, &key).await.unwrap();
    let home = directory.path().join("keys");
    for copy in ["primary", "secondary"] {
        assert!(home.join("log").join(copy).exists(), "{copy}");
        assert!(!home.join(copy).exists(), "RTDB's own key home stays untouched: {copy}");
    }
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
    let records = rtdb_cell_registers::records::ControlRecords::new(register_store(&bound).await.unwrap());
    records.bind_pool_domain(&rtdb_store::register::Pool::new("pool"), &right.binding().unwrap()).await.unwrap();
    bound_key_home(&bound, &records, &scope).await.unwrap();
    let misled = Bound::open(&wrong, rtdb_effects::system::effects()).await.unwrap();
    let refused = bound_key_home(&misled, &records, &scope).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_registers::errors::POOL_DOMAIN);
    assert!(!directory.path().join("empty-keys").exists(), "nothing is opened under the wrong name");
}

#[test]
fn a_binding_names_each_medium_that_can_be_empty() {
    let config = crate::config::ResolvedConfig::decode(crate::config::tests::CLOUD).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud document") };
    let bound = config.deployment.binding().unwrap();
    let changed = |change: fn(&mut crate::deployment::Cloud)| {
        let mut cloud = cloud.clone();
        change(&mut cloud);
        Deployment::Cloud(cloud).binding().unwrap()
    };
    let elsewhere = || crate::deployment::CloudObjects::S3(crate::deployment::S3Location { bucket: "elsewhere".into(), prefix: None });
    assert_ne!(changed(|cloud| cloud.domain = "other".into()), bound);
    assert_ne!(changed(|cloud| cloud.keys.primary_bucket = "elsewhere".into()), bound);
    assert_ne!(changed(|cloud| cloud.keys.replica_bucket = "elsewhere".into()), bound);
    assert_ne!(changed(|cloud| cloud.log.registers.bucket = "elsewhere".into()), bound);
    assert_ne!(changed(|cloud| cloud.log.keys.primary_bucket = "elsewhere".into()), bound);
    assert_ne!(changed(|cloud| cloud.log.keys.replica_bucket = "elsewhere".into()), bound);
    let mut moved = cloud.clone();
    moved.objects = elsewhere();
    assert_ne!(Deployment::Cloud(moved).binding().unwrap(), bound);
}

#[test]
fn one_medium_has_one_name_however_the_document_spells_it() {
    let place = tempfile::tempdir().unwrap();
    let cell = place.path().join("cell");
    let absent = local(&cell).binding().unwrap();
    std::fs::create_dir_all(cell.join("keys")).unwrap();
    let bound = local(&cell).binding().unwrap();
    assert_eq!(absent, bound, "the first process creates the names that it bound");
    std::os::unix::fs::symlink(&cell, place.path().join("link")).unwrap();
    for (directory, keys) in [
        (cell.clone(), cell.join("../cell/keys")),
        (cell.clone(), place.path().join("link/keys")),
        (place.path().join("link"), cell.join("keys")),
        (place.path().join("link/../cell"), cell.join("./keys/")),
    ] {
        let mut spelled = local(&directory);
        let Deployment::Local(named) = &mut spelled else { unreachable!() };
        named.keys.directory = keys;
        assert_eq!(spelled.binding().unwrap(), bound);
        assert!(spelled.same_registers(&local(&cell)).unwrap());
    }
    let mut elsewhere = local(&cell);
    let Deployment::Local(named) = &mut elsewhere else { unreachable!() };
    named.keys.directory = place.path().join("keys");
    assert_ne!(elsewhere.binding().unwrap(), bound);

    let config = crate::config::ResolvedConfig::decode(crate::config::tests::CLOUD).unwrap();
    let Deployment::Cloud(cloud) = &config.deployment else { panic!("a cloud document") };
    let of = |objects| { let mut cloud = cloud.clone(); cloud.objects = objects; Deployment::Cloud(cloud) };
    let s3 = |prefix: Option<&str>| of(crate::deployment::CloudObjects::S3(crate::deployment::S3Location {
        bucket: "objects".into(), prefix: prefix.map(str::to_owned),
    }));
    let azure = |container: &str| of(crate::deployment::CloudObjects::Azure {
        storage_account: "account".into(), container: container.into(), prefix: None, token_file: "/token".into(), ca_certificate: "ca".into(),
    });
    let gcs = |bucket: &str| of(crate::deployment::CloudObjects::Gcs {
        project_id: "project".into(), bucket: bucket.into(), prefix: None, token_file: "/token".into(), ca_certificate: "ca".into(),
    });
    assert_eq!(s3(None).binding().unwrap(), s3(Some("")).binding().unwrap());
    for named in [s3(Some("cells/a")), azure("objects"), gcs("objects")] { named.validate().unwrap(); }
    for misspelled in [s3(Some("cells/a/")), s3(Some("/cells/a")), azure("Objects"), azure("objects/"), gcs("Objects"), gcs("gs://objects")] {
        misspelled.validate().unwrap_err();
    }
}

#[tokio::test]
async fn a_cloud_deployment_without_an_aws_credential_selection_refuses_to_bind() {
    let config = crate::config::ResolvedConfig::decode(crate::config::tests::CLOUD).unwrap();
    let error = Bound::open(&config.deployment, rtdb_effects::system::effects()).await.err().unwrap();
    assert_eq!(error.code, rtdb_identity_aws::errors::AWS_CREDENTIALS);
}

#[test]
fn a_cloud_document_decodes_its_aws_settings_from_the_root_environment_only() {
    let environment = crate::secret::Environment::from_map([
        ("RTDB_AWS_CREDENTIALS".to_owned(), "process".to_owned()),
    ].into());
    let error = crate::config::ResolvedConfig::decode_with_environment(crate::config::tests::CLOUD, &environment).unwrap_err();
    assert_eq!(error.code, rtdb_identity_aws::errors::AWS_CREDENTIALS);
}
