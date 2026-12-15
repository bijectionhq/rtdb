use rtdb_blob::StorageRoot;
use rtdb_gcs::GcsConfig;

#[test]
fn object_prefix_preserves_the_partition_root() {
    let mut config = GcsConfig::new("project", "bucket");
    assert_eq!(config.object_prefix(&StorageRoot::root()).unwrap(), None);
    config.prefix = Some("deployment/db".into());
    assert_eq!(
        config.object_prefix(&StorageRoot::parse("parts/3/v06").unwrap()).unwrap().unwrap().as_str(),
        "deployment/db/parts/3/v06"
    );
    config.prefix = Some("../other".into());
    assert!(config.object_prefix(&StorageRoot::parse("v06").unwrap()).is_err());
}
