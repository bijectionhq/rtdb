//! Compiles the tx outcome/retry family's protobuf schema (`proto/outcome.proto`, Pass B §3.3). Its schema identity is
//! derived where the family is framed: the `rtdb.fold.TxBatch` section's `SchemaId` covers this descriptor.
//!
//! A declared schema's column types are rtdb-fold-persisted's `rtdb.fold.LogicalFields` (`registers.proto`), whose
//! Rust types that crate generates: they are extern here.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    println!("cargo:rerun-if-changed=../fold-persisted/proto");
    println!("cargo:rerun-if-changed=../catalog/proto");
    println!("cargo:rerun-if-changed=../format/proto/trie.proto");
    // Its handwritten Debug hides the hold.
    config.skip_debug([".rtdb.tx.HeldErasureLosses.Line"]);
    config.extern_path(".rtdb.fold", "::rtdb_fold_persisted::proto");
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    config.compile_protos(&["proto/outcome.proto"], &["proto", "../fold-persisted/proto", "../format/proto", "../catalog/proto"])?;
    Ok(())
}
