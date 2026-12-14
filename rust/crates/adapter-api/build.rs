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
    println!("cargo:rerun-if-changed=../../proto/rtdb.admission.v1.proto");
    config.extern_path(".rtdb.admission.v1", "::rtdb_wire::admission::v1");
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.bytes(["."]);
    config.enable_type_names();
    config.skip_source_info();
    let out = std::path::PathBuf::from(std::env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?);
    config.file_descriptor_set_path(out.join("adapter-descriptor.bin"));
    config.compile_protos(&protos, &include)?;
    Ok(())
}
