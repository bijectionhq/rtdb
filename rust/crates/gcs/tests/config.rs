use rtdb_blob::StorageRoot;
use rtdb_gcs::GcsConfig;

#[test]
fn object_prefix_preserves_the_partition_root() {
    let mut config = GcsConfig::new("project", "bucket");
    assert_eq!(StorageRoot::root().object_prefix(config.prefix.as_deref()).unwrap(), None);
    config.prefix = Some("deployment/db".into());
    assert_eq!(
        StorageRoot::parse("parts/3/v06").unwrap().object_prefix(config.prefix.as_deref()).unwrap().unwrap().as_str(),
        "deployment/db/parts/3/v06"
    );
    config.prefix = Some("../other".into());
    assert!(StorageRoot::parse("v06").unwrap().object_prefix(config.prefix.as_deref()).is_err());
}
