fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = "../../proto";
    let placed = "../../proto/rtdb.shard.placed.proto";
    println!("cargo:rerun-if-changed={placed}");
    println!("cargo:rerun-if-changed=../../proto/rtdb.error.v1.proto");

    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.enable_type_names();
    config.type_name_domain(["."], "type.googleapis.com");
    config.extern_path(".rtdb.error.v1", "::rtdb_wire::error::v1");
    let include = [std::path::PathBuf::from(root), protoc_bin_vendored::include_path()?];
    config.compile_protos(&[placed], &include)?;
    Ok(())
}
