use std::collections::BTreeMap;
use crate::configuration::validate_configuration;

fn config(directory: &str, cache: &str) -> String {
    format!("\
deployment:
  local:
    directory: '{directory}'
    trust: /runtime/trust.pem
    identity: {{certificate: /runtime/node.pem, privateKey: /runtime/node.key}}
    keepers: {{zones: [euw1-az1], quietMs: 1000}}
    domain: measured
    keys: {{directory: /runtime/keys}}
    clientTls: {{certificate: /runtime/client.pem, privateKey: /runtime/client.key}}
process:
  node: {{peer: '127.0.0.1:3001', cache: '{cache}', quotaBytes: 1024, maxRecordBytes: 64}}
")
}

#[test]
fn only_a_local_cell_directory_beneath_the_mount_is_measured() {
    let proof = validate_configuration(&config("/measured-objects/cell", "/runtime/cache"), BTreeMap::new(), "measured_db").unwrap();
    assert_eq!(proof["databases"][0]["name"], "measured_db");
    assert_eq!(proof["databases"][0]["cell_directory"], "/measured-objects/cell");
    assert_eq!(proof["databases"][0]["objects_path"], "/measured-objects/cell/objects/measured");
    assert_eq!(proof["databases"][0]["cache_path"], "/runtime/cache");
    assert_eq!(proof["attached_databases_allowed"], false);
    assert_eq!(proof["runtime_configuration_changes_allowed"], false);
    for (directory, cache) in [
        ("/measured-objects-neighbor", "/runtime/cache"),
        ("/measured-objects/../escape", "/runtime/cache"),
        ("/measured-objects/cell", "/measured-objects/cache"),
        ("/measured-objects/cell", "/"),
    ] {
        assert!(validate_configuration(&config(directory, cache), BTreeMap::new(), "measured_db").is_err(), "{directory} {cache}");
    }
}

#[test]
fn the_explicit_container_environment_is_digested_and_resolves_no_path() {
    let text = config("/measured-objects/cell", "/runtime/cache");
    let empty = validate_configuration(&text, BTreeMap::new(), "measured_db").unwrap();
    let named = validate_configuration(&text, BTreeMap::from([("TZ".into(), "UTC".into())]), "measured_db").unwrap();
    assert_ne!(empty["environment_sha256"], named["environment_sha256"]);
    let referenced = text.replace("directory: '/measured-objects/cell'", "directory: !Env CELL");
    assert!(validate_configuration(&referenced, BTreeMap::from([("CELL".into(), "/measured-objects/cell".into())]), "measured_db").is_err());
}
