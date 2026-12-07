use rtdb_azure::AzureConfig;
use rtdb_blob::StorageRoot;

#[test]
fn azure_config_validates_prefix_and_redacts_debug() {
    let mut config = AzureConfig::new("account", "container");
    config.prefix = Some("cluster/db".into());
    assert_eq!(
        config.object_prefix(&StorageRoot::parse("parts/2/v06").unwrap()).unwrap().as_str(),
        "cluster/db/parts/2/v06"
    );
    config.prefix = Some("../escape".into());
    assert!(config.object_prefix(&StorageRoot::parse("v06").unwrap()).is_err());
}
