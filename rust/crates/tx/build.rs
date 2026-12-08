//! Compiles the tx outcome/retry family's protobuf schema (`proto/outcome.proto`, Pass B §3.3). Its schema identity is
//! derived where the family is framed: the `rtdb.fold.TxBatch` section's `SchemaId` covers this descriptor.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    config.compile_protos(&["proto/outcome.proto"], &["proto"])?;
    Ok(())
}
