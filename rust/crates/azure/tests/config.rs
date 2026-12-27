use rtdb_azure::AzureConfig;
use rtdb_blob::StorageRoot;

#[test]
fn azure_config_validates_prefix_and_redacts_debug() {
    let mut config = AzureConfig::new("account", "container");
    assert_eq!(StorageRoot::root().object_prefix(config.prefix.as_deref()).unwrap(), None);
    config.prefix = Some("cluster/db".into());
    assert_eq!(
        StorageRoot::parse("parts/2/v06").unwrap().object_prefix(config.prefix.as_deref()).unwrap().unwrap().as_str(),
        "cluster/db/parts/2/v06"
    );
    config.prefix = Some("../escape".into());
    assert!(StorageRoot::parse("v06").unwrap().object_prefix(config.prefix.as_deref()).is_err());
    let secret = "sample-signed-token";
    config.storage_account_endpoint = Some(format!("https://example.test/?sig={secret}"));
    let debug = format!("{config:?}");
    assert!(debug.contains("[redacted]"));
    assert!(!debug.contains(secret));
}
