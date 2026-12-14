fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    let include = [
        std::path::PathBuf::from(root),
        protoc_bin_vendored::include_path()?,
    ];
    let core_protos = [
        "../../proto/rtdb.admission.v1.proto",
        "../../proto/rtdb.error.v1.proto",
        "../../proto/rtdb.session.v1.proto",
        "../../proto/rtdb.gateway.v1.proto",
        "../../proto/rtdb.v1.proto",
        "../../proto/rtdb.admin.v1.proto",
        "../../proto/rtdb.shard.v1.proto",
    ];
    for proto in &core_protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    let mut core_config = prost_build::Config::new();
    core_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    core_config.enable_type_names();
    core_config.type_name_domain(["."], "type.googleapis.com");
    // A native reply frame carries an Arrow IPC message that keeps its memory charge until the frame is encoded.
    core_config.bytes([".rtdb.v1.QueryFrame", ".rtdb.v1.ChangesFrame"]);
    core_config.compile_protos(&core_protos, &include)?;

    let birth_proto = "../history/proto/birth.proto";
    println!("cargo:rerun-if-changed={birth_proto}");
    let mut birth_config = prost_build::Config::new();
    birth_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    birth_config.compile_protos(&[birth_proto], &["../history/proto"])?;

    Ok(())
}
