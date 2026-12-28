#[cfg(not(feature = "founder"))]
fn main() {}

#[cfg(feature = "founder")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto");
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.compile_protos(&["proto/founder_authority.proto"], &["proto"])?;
    Ok(())
}
