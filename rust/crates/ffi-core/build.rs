fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=include/rtdb.proto");
    println!("cargo::rerun-if-changed=../../proto");
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.extern_path(".rtdb.v1.tables", "::rtdb_adapter_api::v1::tables");
    config.extern_path(".rtdb.error.v1", "::rtdb_wire::error::v1");
    let include: [std::path::PathBuf; 3] = ["include".into(), "../../proto".into(), protoc_bin_vendored::include_path()?];
    config.compile_protos(&["include/rtdb.proto"], &include)?;
    Ok(())
}
