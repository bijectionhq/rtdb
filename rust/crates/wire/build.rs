fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/basis.proto");
    let mut basis = prost_build::Config::new();
    basis.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    basis.btree_map(["."]);
    basis.compile_protos(&["proto/basis.proto"], &[std::path::PathBuf::from("proto"), protoc_bin_vendored::include_path()?])?;

    let root = "../../proto";
    let include = [
        std::path::PathBuf::from(root),
        protoc_bin_vendored::include_path()?,
    ];
    let mut core_protos = vec![
        "../../proto/rtdb.error.v1.proto",
        "../../proto/rtdb.session.v1.proto",
        "../../proto/rtdb.gateway.v1.proto",
        "../../proto/v1/basis.proto",
        "../../proto/admin/messages.proto",
        "../../proto/peer/mark.proto",
    ];
    if cfg!(feature = "operator") {
        core_protos.push("../../proto/operator/messages.proto");
    }
    for proto in &core_protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    let mut core_config = prost_build::Config::new();
    core_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    core_config.enable_type_names();
    core_config.type_name_domain(["."], "type.googleapis.com");
    core_config.type_name_domain([".rtdb.operator.v1"], "");
    // A native reply frame carries an Arrow IPC message that keeps its memory charge until the frame is encoded.
    core_config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    core_config.file_descriptor_set_path(out.join("core-descriptor.bin"));
    let files = core_config.load_fds(&core_protos, &include)?;
    rtdb_wire_build::write(&files, &out, |package| match package {
        "google.protobuf" => "::prost_types".to_owned(),
        "rtdb.peer.v1" => "crate::idle_owner::v1".to_owned(),
        package => format!("crate::{}", package.trim_start_matches("rtdb.").replace('.', "::")),
    })?;
    core_config.compile_fds(files)?;
    Ok(())
}
