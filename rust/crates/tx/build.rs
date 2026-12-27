//! Compiles the tx outcome/retry family's protobuf schema (`outcome.proto`, Pass B §3.3) into the Rust types of this crate.
//! rtdb-fold-persisted owns the file beside the sections that it imports and that import it, and derives its schema identity:
//! the `rtdb.fold.TxBatch` section's `SchemaId` covers this descriptor.
//!
//! A declared schema's column types are rtdb-fold-persisted's `rtdb.fold.LogicalFields` (`registers.proto`), whose
//! Rust types that crate generates: they are extern here.

use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    config.extern_path(".rtdb.fold", "::rtdb_fold_persisted::proto");
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    let sections = imported("rtdb-fold-persisted")?;
    let outcome = sections.join("outcome.proto");
    config.compile_protos(&[outcome], &[sections, imported("rtdb-format")?, imported("rtdb-catalog")?])?;
    Ok(())
}

/// The proto directory that the crate `owner` publishes to its dependents through its `links` key.
fn imported(owner: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let variable = format!("DEP_{}_PROTO", owner.to_uppercase().replace('-', "_"));
    let directory = PathBuf::from(std::env::var_os(&variable).ok_or_else(|| format!("{variable} is absent"))?);
    println!("cargo:rerun-if-changed={}", directory.display());
    Ok(directory)
}
