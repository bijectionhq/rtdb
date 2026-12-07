fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    let include = [
        std::path::PathBuf::from(root),
        protoc_bin_vendored::include_path()?,
    ];
    let adapter_protos = [
        "../../proto/rtdb.data.v1.proto",
        "../../proto/rtdb.cell.v1.proto",
    ];
    let core_protos = [
        "../../proto/rtdb.error.v1.proto",
        "../../proto/rtdb.session.v1.proto",
        "../../proto/rtdb.gateway.v1.proto",
        "../../proto/rtdb.v1.proto",
        "../../proto/rtdb.admin.v1.proto",
    ];
    for proto in adapter_protos.iter().chain(core_protos.iter()) {
        println!("cargo:rerun-if-changed={proto}");
    }

    let mut adapter_config = prost_build::Config::new();
    adapter_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    adapter_config.bytes(["."]);
    adapter_config.compile_protos(&adapter_protos, &include)?;

    let mut core_config = prost_build::Config::new();
    core_config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    core_config.enable_type_names();
    core_config.type_name_domain(["."], "type.googleapis.com");
    core_config.compile_protos(&core_protos, &include)?;

    Ok(())
}
