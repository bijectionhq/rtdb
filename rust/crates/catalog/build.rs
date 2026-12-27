use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::metadata=proto={}/proto", std::env::var("CARGO_MANIFEST_DIR")?);
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    config.compile_protos(&["proto/publication.proto"], &["proto".into(), imported("rtdb-format")?])?;
    Ok(())
}

/// The proto directory that the crate `owner` publishes to its dependents through its `links` key.
fn imported(owner: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let variable = format!("DEP_{}_PROTO", owner.to_uppercase().replace('-', "_"));
    let directory = PathBuf::from(std::env::var_os(&variable).ok_or_else(|| format!("{variable} is absent"))?);
    println!("cargo:rerun-if-changed={}", directory.display());
    Ok(directory)
}
