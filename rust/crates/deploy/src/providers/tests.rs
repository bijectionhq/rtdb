use rtdb_budget::kernel::{DatabaseId, KeyName};
use rtdb_keys::GenerationState;

use super::*;
use crate::deployment::{FileKeyHome, Keepers, Local};

fn local(directory: &Path) -> Deployment {
    let file = |name: &str| directory.join(name);
    Deployment::Local(Local {
        directory: directory.to_owned(),
        trust: file("trust.pem"),
        identity: CertificateFiles { certificate: file("node.pem"), private_key: file("node.key") },
        keepers: Keepers { zones: vec!["a".into()], quiet_ms: 1000 },
        domain: "local".into(),
        keys: FileKeyHome { directory: directory.join("keys") },
        client_tls: CertificateFiles { certificate: file("client.pem"), private_key: file("client.key") },
    })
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

    let home = key_home(&deployment).await.unwrap();
    assert_eq!(home.domain().as_str(), "local");
    let scope = PoolAddress::new("cell", "pool").unwrap();
    let media = domain_media(&deployment, &home, &scope, &effects).await.unwrap();
    assert!(matches!(media.storage.keys, Keys::Retiring(_)), "a node over a storage domain holds the retirement");
    assert!(media.storage.objects.retirement.is_some(), "a node over a storage domain holds the provider retirement");
    assert!(directory.path().join("objects").exists());
    let generation = KeyName { domain: DatabaseId([3; 32]), generation: 1 };
    media.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(media.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);

    let worker = worker_storage_media(&deployment, &home, &scope, &effects).await.unwrap();
    assert!(matches!(worker.keys, Keys::Shared(_)), "a worker holds only a shared key service");
    assert!(worker.objects.retirement.is_none(), "a worker holds no provider retirement");
    assert_eq!(worker.keys.service().state(generation).await.unwrap(), GenerationState::Live);
    assert!(directory.path().join("keys").exists());
}
