use rtdb_gcs::GcsConfig;
use rtdb_types::store::ObjectKey;

#[test]
fn object_prefix_preserves_the_partition_root() {
    let mut config = GcsConfig::new("project", "bucket");
    config.prefix = Some("deployment/db".into());
    assert_eq!(config.object_prefix(&ObjectKey::new("parts/3/v06").unwrap()).unwrap().as_str(), "deployment/db/parts/3/v06");
    config.prefix = Some("../other".into());
    assert!(config.object_prefix(&ObjectKey::new("v06").unwrap()).is_err());
}
