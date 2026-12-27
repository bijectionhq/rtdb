fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A program finds the library beside itself, wherever the package was unpacked.
    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("macos") {
        println!("cargo::rustc-link-arg-cdylib=-Wl,-install_name,@rpath/librtdb.dylib");
    }

    println!("cargo::rerun-if-changed=include/rtdb.proto");
    println!("cargo::rerun-if-changed=../../proto");
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.extern_path(".rtdb.data.v1", "::rtdb_adapter_api::data::v1");
    config.extern_path(".rtdb.error.v1", "::rtdb_wire::error::v1");
    config.extern_path(".rtdb.admission.v1", "::rtdb_wire::admission::v1");
    let include: [std::path::PathBuf; 3] = ["include".into(), "../../proto".into(), protoc_bin_vendored::include_path()?];
    config.compile_protos(&["include/rtdb.proto"], &include)?;
    Ok(())
}
