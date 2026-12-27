//! Compile and publish the transaction schema and the fields shared with persisted sections.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::metadata=proto={}/proto", std::env::var("CARGO_MANIFEST_DIR")?);
    println!("cargo:rerun-if-changed=proto");
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.compile_protos(&["proto/outcome.proto"], &["proto"])?;
    Ok(())
}
