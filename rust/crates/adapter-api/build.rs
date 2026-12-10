fn main() -> Result<(), Box<dyn std::error::Error>> {
    let include = [
        std::path::PathBuf::from("../../proto"),
        protoc_bin_vendored::include_path()?,
    ];
    let protos = [
        "../../proto/rtdb.data.v1.proto",
        "../../proto/rtdb.cell.v1.proto",
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes(["."]);
    config.compile_protos(&protos, &include)?;
    Ok(())
}
