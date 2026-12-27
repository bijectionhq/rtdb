use rtdb_blob::StorageRoot;
use rtdb_s3::S3Config;

#[test]
fn s3_config_validates_prefix_and_preserves_explicit_fields() {
    let mut config = S3Config::new("bucket");
    assert!(!config.requester_pays);
    assert_eq!(StorageRoot::root().object_prefix(config.prefix.as_deref()).unwrap(), None);
    config.region = Some("eu-west-1".into());
    config.prefix = Some("deployment/db".into());
    config.path_style_access_enabled = true;
    let root = StorageRoot::parse("parts/1/v06_e11").unwrap();
    assert_eq!(root.object_prefix(config.prefix.as_deref()).unwrap().unwrap().as_str(), "deployment/db/parts/1/v06_e11");

    config.prefix = Some("../escape".into());
    assert!(StorageRoot::parse("v06").unwrap().object_prefix(config.prefix.as_deref()).is_err());
}
